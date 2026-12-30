import json
import logging
import os

from sqlalchemy import text

from .extensions import db

logger = logging.getLogger(__name__)


def prepare_restored_database(path: str) -> None:
    """Validate and migrate an isolated backup before replacing the live file."""
    import sqlite3
    from contextlib import closing
    from flask import Flask, current_app

    with closing(sqlite3.connect(path)) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not {'sources', 'channels', 'app_settings'}.issubset(tables):
            raise ValueError('Backup is missing FastChannels tables.')
        if conn.execute('PRAGMA quick_check').fetchone()[0] != 'ok':
            raise ValueError('Backup failed the SQLite integrity check.')

    restore_app = Flask('fastchannels_restore')
    restore_app.config.update(current_app.config)
    restore_app.config['SQLALCHEMY_DATABASE_URI'] = f'sqlite:///{path}'
    db.init_app(restore_app)
    with restore_app.app_context():
        try:
            # A backup is always an existing install. Older backups without
            # lite_mode receive the upgrade default, regardless of FC_SCHEMA_READY.
            ensure_runtime_schema(fresh_install=False)
        finally:
            db.session.remove()
            db.engine.dispose()
    # Include any WAL commits in the file that will be moved into place.
    with closing(sqlite3.connect(path)) as conn:
        if conn.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0] != 0:
            raise RuntimeError('Could not checkpoint the restored database.')

_DEFAULT_FEEDS = (
    {
        "slug": "default",
        "name": "Default",
        "description": "Built-in feed with all enabled channels.",
        "filters": "{}",
        "chnum_start": 5000,
        "is_enabled": 1,
    },
)


def _merge_source_name(conn, old_name: str, new_name: str) -> None:
    old_rows = conn.execute(
        text("SELECT id FROM sources WHERE name = :name ORDER BY id"),
        {"name": old_name},
    ).fetchall()
    if not old_rows:
        return

    new_row = conn.execute(
        text("SELECT id FROM sources WHERE name = :name ORDER BY id LIMIT 1"),
        {"name": new_name},
    ).fetchone()

    if not new_row:
        conn.execute(
            text("UPDATE sources SET name = :new_name WHERE name = :old_name"),
            {"new_name": new_name, "old_name": old_name},
        )
        return

    target_source_id = new_row[0]
    for (old_source_id,) in old_rows:
        channel_rows = conn.execute(
            text(
                "SELECT id, source_channel_id FROM channels "
                "WHERE source_id = :source_id ORDER BY id"
            ),
            {"source_id": old_source_id},
        ).fetchall()

        for old_channel_id, source_channel_id in channel_rows:
            existing_channel = conn.execute(
                text(
                    "SELECT id FROM channels "
                    "WHERE source_id = :source_id AND "
                    "((source_channel_id = :source_channel_id) OR "
                    "(:source_channel_id IS NULL AND source_channel_id IS NULL)) "
                    "ORDER BY id LIMIT 1"
                ),
                {
                    "source_id": target_source_id,
                    "source_channel_id": source_channel_id,
                },
            ).fetchone()

            if existing_channel:
                conn.execute(
                    text(
                        "UPDATE programs SET channel_id = :target_channel_id "
                        "WHERE channel_id = :old_channel_id"
                    ),
                    {
                        "target_channel_id": existing_channel[0],
                        "old_channel_id": old_channel_id,
                    },
                )
                if conn.execute(text(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='channel_numbers'"
                )).fetchone():
                    conn.execute(
                        text("DELETE FROM channel_numbers WHERE channel_id = :channel_id"),
                        {"channel_id": old_channel_id},
                    )
                conn.execute(
                    text("DELETE FROM channels WHERE id = :channel_id"),
                    {"channel_id": old_channel_id},
                )
                continue

            conn.execute(
                text("UPDATE channels SET source_id = :target_source_id WHERE id = :channel_id"),
                {
                    "target_source_id": target_source_id,
                    "channel_id": old_channel_id,
                },
            )

        conn.execute(text("DELETE FROM sources WHERE id = :source_id"), {"source_id": old_source_id})


def _fold_into_free_networks(conn) -> None:
    """Move Adult Swim, Bally Sports Live and Hallmark into Free Networks, whose
    networks they now are (app/folded_sources.py). Runs while an old source row
    exists, so it is a no-op on fresh installs and after it has run.

    Channel rows move in place: same id, so channel numbers, locks, Gracenote
    IDs, name/logo/category overrides, enabled state, guide and feed channel
    lists all stay. source_channel_id becomes "<old source>.<old id>" and the
    stream URL is wrapped as freenet://<old source>/<old URL>, which is what a
    Free Networks scrape writes for them. Outputs keep the old tvg-ids, play
    URLs and feed source names (app/folded_sources.py).

    On/off carries over: a folded source that was on turns Free Networks on;
    if Free Networks was off, every one of its other networks starts unticked,
    and if it was on, a folded source that was off is unticked.
    """
    import json
    from urllib.parse import quote
    from .folded_sources import FOLDED, HOST

    names = list(FOLDED)
    marks = ", ".join(f":n{i}" for i in range(len(names)))
    params = {f"n{i}": n for i, n in enumerate(names)}
    old = conn.execute(
        text(f"SELECT id, name, is_enabled FROM sources WHERE name IN ({marks}) ORDER BY id"), params,
    ).fetchall()
    if not old:
        return

    host = conn.execute(
        text("SELECT id, is_enabled, config FROM sources WHERE name = :n"), {"n": HOST},
    ).fetchone()
    if host is None:
        values = {"name": HOST, "display_name": "Free Networks", "scrape_interval": 360,
                  "is_enabled": 0, "config": "{}", "epg_only": 0}
        # Fill any NOT NULL column without a SQL default (create_all leaves some).
        for _cid, col, _type, notnull, dflt, pk in conn.execute(text("PRAGMA table_info(sources)")):
            if not pk and notnull and dflt is None and col not in values:
                values[col] = 'inherit' if col == 'new_channel_policy' else 0
        cols = ", ".join(values)
        conn.execute(text(f"INSERT INTO sources ({cols}) VALUES ({', '.join(':' + c for c in values)})"), values)
        host = conn.execute(
            text("SELECT id, is_enabled, config FROM sources WHERE name = :n"), {"n": HOST},
        ).fetchone()
    host_id, host_on, raw_cfg = host[0], bool(host[1]), host[2]
    try:
        cfg = json.loads(raw_cfg) if isinstance(raw_cfg, str) else dict(raw_cfg or {})
    except (TypeError, ValueError):
        cfg = {}
    if not isinstance(cfg, dict):
        cfg = {}
    disabled = {k.strip() for k in str(cfg.get("disabled_networks") or "").split(",") if k.strip()}
    on = {name for _id, name, enabled in old if enabled}
    turn_on = False
    if host_on:
        disabled -= on
        disabled |= {name for _id, name, enabled in old if not enabled}
    elif on:
        try:
            from .scrapers.free_networks import NETWORKS
            disabled = {n.key for n in NETWORKS} - on
            turn_on = True
        except Exception:
            logger.exception("Free Networks fold: could not read the network list; leaving Free Networks off "
                             "(turn it on and untick the networks you don't want)")
    cfg["disabled_networks"] = ",".join(sorted(disabled))
    conn.execute(
        text("UPDATE sources SET config = :cfg" + (", is_enabled = 1" if turn_on else "") + " WHERE id = :id"),
        {"cfg": json.dumps(cfg), "id": host_id},
    )

    moved = merged = 0
    for old_id, name, _enabled in old:
        for ch_id, scid, stream_url in conn.execute(
            text("SELECT id, source_channel_id, stream_url FROM channels WHERE source_id = :s"), {"s": old_id},
        ).fetchall():
            new_scid = f"{name}.{scid}"
            existing = conn.execute(
                text("SELECT id FROM channels WHERE source_id = :s AND source_channel_id = :c"),
                {"s": host_id, "c": new_scid},
            ).fetchone()
            if existing:
                # Moved before, then an older image brought the source back:
                # keep the first-moved row (the user's numbers and settings).
                for table in ("programs", "channel_numbers", "feed_channel_numbers"):
                    if not conn.execute(text("SELECT 1 FROM sqlite_master WHERE type='table' AND name=:t"),
                                        {"t": table}).fetchone():
                        continue
                    conn.execute(text(f"DELETE FROM {table} WHERE channel_id = :c"), {"c": ch_id})
                conn.execute(text("DELETE FROM channels WHERE id = :c"), {"c": ch_id})
                merged += 1
                continue
            conn.execute(
                text("UPDATE channels SET source_id = :s, source_channel_id = :c, stream_url = :u WHERE id = :id"),
                {"s": host_id, "c": new_scid, "id": ch_id,
                 "u": f"freenet://{name}/{quote(stream_url, safe='')}" if stream_url else None},
            )
            moved += 1
        conn.execute(text("DELETE FROM source_cache WHERE source_id = :s"), {"s": old_id})
        conn.execute(text("DELETE FROM sources WHERE id = :s"), {"s": old_id})
    logger.info("Folded %s into Free Networks: %d channels moved%s; Free Networks %s, unticked networks: %d",
                ", ".join(name for _id, name, _e in old), moved,
                f", {merged} duplicates dropped" if merged else "",
                "turned on" if turn_on else ("on" if host_on else "off"), len(disabled))


def _ensure_app_settings_row(conn) -> None:
    """Create the app_settings singleton (id=1) if it's missing.

    The one-time migrations below record that they ran by UPDATEing *_done flags
    on this row, so it has to exist before any of them runs. A bare
    `INSERT OR IGNORE ... (id) VALUES (1)` is not enough: on a table built by
    db.create_all() some columns are NOT NULL with only a Python-side default,
    and OR IGNORE swallows that NOT NULL violation as silently as it swallows a
    duplicate key — no row, no error (#70). So every NOT NULL column lacking a
    SQL default is filled in explicitly from the model's default.
    """
    if conn.execute(text("SELECT 1 FROM app_settings WHERE id = 1")).fetchone():
        return
    from .models import AppSettings
    values = {"id": 1}
    # PRAGMA table_info: (cid, name, type, notnull, dflt_value, pk)
    for _cid, name, _type, notnull, dflt, pk in conn.execute(text("PRAGMA table_info(app_settings)")):
        if pk or not notnull or dflt is not None:
            continue
        col = AppSettings.__table__.columns.get(name)
        default = getattr(getattr(col, "default", None), "arg", None)
        values[name] = 0 if default is None or callable(default) else default
    cols = ", ".join(values)
    params = ", ".join(f":{k}" for k in values)
    conn.execute(text(f"INSERT INTO app_settings ({cols}) VALUES ({params})"), values)
    logger.info("Created app_settings row")


def _mark_migration_done(conn, flag: str) -> None:
    """Set a one-time migration's *_done flag, and say so loudly if it didn't stick.

    An UPDATE that matches no row succeeds silently, which is how a migration
    ends up re-running against a populated database on the next restart.
    """
    result = conn.execute(text(f"UPDATE app_settings SET {flag} = 1 WHERE id = 1"))
    if result.rowcount != 1:
        logger.error(
            "Could not record %s (app_settings row missing) — this one-time "
            "migration will run again on the next restart", flag,
        )


def _adopt_hulu_link(conn, tables: set) -> None:
    """One Hulu link for the install (app/tve/mvpd/hulu.py): adopt the one the
    Hulu + Live TV source or the shared TV Everywhere account saved. Runs until
    the shared row exists; unlinking keeps the row, so nothing comes back."""
    if not {"sources", "tve_accounts"}.issubset(tables):
        return
    if conn.execute(text("SELECT 1 FROM tve_accounts WHERE provider_id = 'hulu_link'")).fetchone():
        return

    def saved(sql):
        row = conn.execute(text(sql)).fetchone()
        try:
            config = json.loads(row[0] or "{}") if row else {}
        except ValueError:
            return None, {}
        link = config.get("hulu_device")
        ok = isinstance(link, dict) and link.get("device_token") and link.get("serial")
        return (link if ok else None), config

    source_link, source_config = saved("SELECT config FROM sources WHERE name = 'hulu_live'")
    tve_link, _ = saved("SELECT config FROM tve_accounts WHERE provider_id = 'mvpd'")
    # The source's own link, unless its plan has no Live TV and there's another.
    if source_link and tve_link and source_config.get("live_tv") is False:
        source_link = None
    link = source_link or tve_link
    if not link:
        return
    conn.execute(text(
        "INSERT INTO tve_accounts (provider_id, display_name, is_enabled, config, created_at, updated_at)"
        " VALUES ('hulu_link', 'Hulu', 0, :config, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
    ), {"config": json.dumps({"hulu_device": link})})
    logger.info("Adopted the saved Hulu link as the shared one")


def ensure_runtime_schema(*, fresh_install: bool | None = None) -> None:
    # NOTE: the "Migration NNN" labels used in comments/flags below (migration_011_done,
    # migration_012_done, migration_025_done, ...) are this function's own numbering and
    # are unrelated to migrations/NNN_*.py — the numbers don't correspond to each other
    # (e.g. migration_012_done here has no relation to migrations/012_tvtv_program_cache.py).
    engine = db.engine
    if engine.dialect.name != "sqlite":
        return

    with engine.begin() as conn:
        tables = {
            row[0]
            for row in conn.execute(text("SELECT name FROM sqlite_master WHERE type='table'"))
        }
        if fresh_install is None:
            fresh_install = "app_settings" not in tables
        if "app_settings" not in tables or "feeds" not in tables:
            db.create_all()
            tables = {
                row[0]
                for row in conn.execute(text("SELECT name FROM sqlite_master WHERE type='table'"))
            }
        if "feeds" not in tables:
            return

        # feeds.guide_mode: 'mixed' since 6.6.0, when every feed got one playlist.
        # A feed still on 'split' (separate standard and Gracenote playlists)
        # moves here; only a downgrade reads the value. Added first so nothing
        # below, or after boot, can touch the Feed model before the column exists.
        feed_cols = {row[1] for row in conn.execute(text("PRAGMA table_info(feeds)"))}
        if "guide_mode" not in feed_cols:
            conn.execute(text(
                "ALTER TABLE feeds ADD COLUMN guide_mode VARCHAR(16) NOT NULL DEFAULT 'mixed'"
            ))
        else:
            moved = conn.execute(text(
                "UPDATE feeds SET guide_mode = 'mixed' WHERE guide_mode IS NOT 'mixed'"
            )).rowcount
            if moved:
                logger.info('[schema] moved %d feed(s) to one playlist', moved)
        # feeds.source_order: sources numbered first, in order (app/chnum.py).
        if "source_order" not in feed_cols:
            conn.execute(text("ALTER TABLE feeds ADD COLUMN source_order JSON"))

        _adopt_hulu_link(conn, tables)

        # channel_numbers: the one store of channel numbers (app/chnum.py). No
        # foreign key on scope_id: 0, -1 and -2 are the master scopes, the rest
        # feed ids. Created here and not only by db.create_all() so the unique
        # index exists on every install. The app_settings columns hold the
        # master starts and whether the one-time seed below has run.
        conn.execute(text(
            "CREATE TABLE IF NOT EXISTS channel_numbers ("
            " scope_id INTEGER NOT NULL,"
            " channel_id INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,"
            " number INTEGER NOT NULL,"
            " released_at DATETIME,"
            " locked BOOLEAN NOT NULL DEFAULT 0,"
            " PRIMARY KEY (scope_id, channel_id),"
            " CONSTRAINT uq_channel_numbers_scope_number UNIQUE (scope_id, number)"
            ")"
        ))
        conn.execute(text(
            "CREATE INDEX IF NOT EXISTS ix_channel_numbers_channel_id ON channel_numbers (channel_id)"
        ))
        # Feed locks (6.0): a number the user set in a feed's editor.
        cn_cols = {row[1] for row in conn.execute(text("PRAGMA table_info(channel_numbers)"))}
        if "locked" not in cn_cols:
            conn.execute(text(
                "ALTER TABLE channel_numbers ADD COLUMN locked BOOLEAN NOT NULL DEFAULT 0"
            ))
        tables.add("channel_numbers")
        if "app_settings" in tables:
            as_cols = {row[1] for row in conn.execute(text("PRAGMA table_info(app_settings)"))}
            for col, ddl in (("master_chnum_start", "INTEGER"),
                             ("master_gracenote_chnum_start", "INTEGER"),
                             ("chnum_seeded_at", "DATETIME"),
                             ("chnum_unified_at", "DATETIME"),
                             ("chnum_locks_scoped_at", "DATETIME")):
                if col not in as_cols:
                    conn.execute(text(f"ALTER TABLE app_settings ADD COLUMN {col} {ddl}"))

        # source_cache: key/value home for large regenerable scraper caches that
        # used to bloat Source.config (see models.SourceCache). Fresh installs get
        # this via db.create_all(); existing installs need the guard so the table
        # exists before the workers start writing caches.
        if "source_cache" not in tables:
            conn.execute(text(
                "CREATE TABLE IF NOT EXISTS source_cache ("
                " id INTEGER PRIMARY KEY,"
                " source_id INTEGER NOT NULL REFERENCES sources(id),"
                " cache_key VARCHAR(64) NOT NULL,"
                " value JSON,"
                " updated_at DATETIME,"
                " CONSTRAINT uq_source_cache_key UNIQUE (source_id, cache_key)"
                ")"
            ))
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_source_cache_source"
                " ON source_cache (source_id)"
            ))
            tables.add("source_cache")


        # tve_accounts: global TV Everywhere credential store. Sources consume
        # these accounts at resolve time, but credentials are configured once
        # under Settings instead of repeated per TVE-backed source.
        if "tve_accounts" not in tables:
            conn.execute(text(
                "CREATE TABLE IF NOT EXISTS tve_accounts ("
                " id INTEGER PRIMARY KEY,"
                " provider_id VARCHAR(64) NOT NULL UNIQUE,"
                " display_name VARCHAR(128) NOT NULL,"
                " username TEXT,"
                " password TEXT,"
                " is_enabled BOOLEAN NOT NULL DEFAULT 0,"
                " config JSON,"
                " last_auth_status VARCHAR(32),"
                " last_auth_message TEXT,"
                " last_auth_at DATETIME,"
                " created_at DATETIME,"
                " updated_at DATETIME"
                ")"
            ))
            tables.add("tve_accounts")

        # bridge_devices: remembered FastChannels Player devices for the Bridge
        # page's device list (see models.BridgeDevice).
        if "bridge_devices" not in tables:
            conn.execute(text(
                "CREATE TABLE IF NOT EXISTS bridge_devices ("
                " id INTEGER PRIMARY KEY,"
                " address VARCHAR(270) NOT NULL UNIQUE,"
                " label VARCHAR(128),"
                " added_manually BOOLEAN NOT NULL DEFAULT 0,"
                " first_seen_at DATETIME,"
                " last_tuned_at DATETIME,"
                " last_channel_key VARCHAR(255),"
                " ah4c_scripts_version VARCHAR(16)"
                ")"
            ))
            tables.add("bridge_devices")
        else:
            cols = {row[1] for row in conn.execute(text("PRAGMA table_info(bridge_devices)"))}
            if "ah4c_scripts_version" not in cols:
                conn.execute(text("ALTER TABLE bridge_devices ADD COLUMN ah4c_scripts_version VARCHAR(16)"))

        if "app_settings" in tables:
            cols = {
                row[1]
                for row in conn.execute(text("PRAGMA table_info(app_settings)"))
            }
            if "public_base_url" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN public_base_url TEXT"))
            if "timezone_name" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN timezone_name TEXT"))
            if "gracenote_auto_fill" not in cols:
                # Existing installs default ON — preserve current auto-fill behaviour.
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN gracenote_auto_fill BOOLEAN NOT NULL DEFAULT 1"
                ))
            if "gracenote_map_url" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN gracenote_map_url TEXT"))
            if "gracenote_exclusions_url" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN gracenote_exclusions_url TEXT"))
            if "migration_011_done" not in cols:
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN migration_011_done BOOLEAN NOT NULL DEFAULT 0"
                ))
            if "migration_012_done" not in cols:
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN migration_012_done BOOLEAN NOT NULL DEFAULT 0"
                ))
            if "migration_025_done" not in cols:
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN migration_025_done BOOLEAN NOT NULL DEFAULT 0"
                ))
            if "user_disabled_repair_done" not in cols:
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN user_disabled_repair_done BOOLEAN NOT NULL DEFAULT 0"
                ))
            if "gracenote_contribution_url" not in cols:
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN gracenote_contribution_url TEXT"
                ))
            if "last_contribution_at" not in cols:
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN last_contribution_at DATETIME"
                ))
            if "dvr_epg_auto_refresh" not in cols:
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN dvr_epg_auto_refresh BOOLEAN NOT NULL DEFAULT 1"
                ))
            if "native_output_enabled" not in cols:
                # Keep existing native URLs working until the user opts out.
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN native_output_enabled BOOLEAN NOT NULL DEFAULT 1"
                ))
            if "image_proxy_enabled" not in cols:
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN image_proxy_enabled BOOLEAN NOT NULL DEFAULT 1"
                ))
            if "epg_program_posters" not in cols:
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN epg_program_posters BOOLEAN NOT NULL DEFAULT 1"
                ))
            if "event_guide_filler" not in cols:
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN event_guide_filler BOOLEAN NOT NULL DEFAULT 1"
                ))
            if "m3u_rewrite_timestamps" not in cols:
                # Experimental Channels DVR directive. Default off because it changes
                # recording-time stream handling and may affect in-progress playback.
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN m3u_rewrite_timestamps BOOLEAN NOT NULL DEFAULT 0"
                ))
            if "auto_allow_new_channels" not in cols:
                # Existing installs default ON — preserve current behaviour where
                # newly-scraped channels flow straight into feeds.  Turning this OFF
                # makes new channels land in the review queue (per-source override
                # via Source.new_channel_policy still wins).
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN auto_allow_new_channels BOOLEAN NOT NULL DEFAULT 1"
                ))
            if "event_channels_skip_review" not in cols:
                # New event channels (fc:event) skip the review queue by default so
                # short-lived events aren't missed waiting for approval (#83).
                # Only affects future inserts; existing pending rows stay pending.
                conn.execute(text(
                    "ALTER TABLE app_settings ADD COLUMN event_channels_skip_review BOOLEAN NOT NULL DEFAULT 1"
                ))
            if "prismcast_url" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN prismcast_url TEXT"))
            if "prismcast_inner_url" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN prismcast_inner_url TEXT"))
            if "prismcast_max_height" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN prismcast_max_height INTEGER NOT NULL DEFAULT 0"))
            if "drm_bridge_enabled" not in cols:
                # False = audit disables DRM channels (legacy); True = keep them active and
                # bridge via PrismCast. Default off so non-PrismCast users are unaffected.
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN drm_bridge_enabled BOOLEAN NOT NULL DEFAULT 0"))
            if "tvtv_cache_last_attempt_at" not in cols:
                # Persistent throttle for startup catch-up. Redis is process-local here,
                # so failed empty-cache refreshes would otherwise rerun on every restart.
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN tvtv_cache_last_attempt_at DATETIME"))
            if "fc_player_bridge_enabled" not in cols:
                # Default off so installs without the FastChannels Player app (app/fc_player/)
                # are unaffected.
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN fc_player_bridge_enabled BOOLEAN NOT NULL DEFAULT 0"))
            if "bridge_enabled" not in cols:
                # The former PrismCast-only switch was also the de facto global
                # bridge policy. Preserve Player-only installations on upgrade.
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN bridge_enabled BOOLEAN NOT NULL DEFAULT 0"))
                conn.execute(text(
                    "UPDATE app_settings SET bridge_enabled = "
                    "CASE WHEN COALESCE(drm_bridge_enabled, 0) OR COALESCE(fc_player_bridge_enabled, 0) "
                    "THEN 1 ELSE 0 END"
                ))
            if "prismcast_enabled" not in cols:
                # Old drm_bridge_enabled specifically meant PrismCast was active.
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN prismcast_enabled BOOLEAN NOT NULL DEFAULT 0"))
                conn.execute(text("UPDATE app_settings SET prismcast_enabled = COALESCE(drm_bridge_enabled, 0)"))
            if "charon_enabled" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN charon_enabled BOOLEAN NOT NULL DEFAULT 0"))
            if "charon_url" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN charon_url TEXT"))
            if "fc_player_bridge_adb_address" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN fc_player_bridge_adb_address TEXT"))
            if "fc_player_bridge_encoder_url" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN fc_player_bridge_encoder_url TEXT"))
            if "fc_player_bridge_idle_stop_enabled" not in cols:
                # Default off — needs Channels DVR (for the activity signal) and/or the
                # FastChannels web player (for the heartbeat signal); neither is guaranteed
                # to be how a given install's viewers actually watch bridged channels.
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN fc_player_bridge_idle_stop_enabled BOOLEAN NOT NULL DEFAULT 0"))
            if "fc_player_bridge_captions_enabled" not in cols:
                # Default on — purely a rendering choice with no operational cost, unlike
                # the other fc_player_bridge_* toggles above.
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN fc_player_bridge_captions_enabled BOOLEAN NOT NULL DEFAULT 1"))
            if "fc_player_bridge_audio_mode" not in cols:
                # 'auto' keeps the player's existing behavior (Dolby passed through when
                # the HDMI device says it accepts it); the other modes are opt-in for
                # capture cards that only handle stereo PCM.
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN fc_player_bridge_audio_mode TEXT NOT NULL DEFAULT 'auto'"))
            if "external_player_enabled" not in cols:
                # Default off — the external tuner API (APITuner, issue #94) is opt-in.
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN external_player_enabled BOOLEAN NOT NULL DEFAULT 0"))
            if "external_player_token" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN external_player_token TEXT"))
            if "external_player_feed_slug" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN external_player_feed_slug VARCHAR(64)"))
            if "adbtuner_enabled" not in cols:
                # Default off — ADBTuner (issue #120) is opt-in like the other capture methods.
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN adbtuner_enabled BOOLEAN NOT NULL DEFAULT 0"))
            if "adbtuner_url" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN adbtuner_url TEXT"))
            if "adbtuner_api_key" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN adbtuner_api_key TEXT"))
            if "adbtuner_list_id" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN adbtuner_list_id INTEGER"))
            if "fc_player_bridge_ah4c_enabled" not in cols:
                # Default off — ah4c (github.com/sullrich/ah4c) is an alternate HDMI-capture
                # front end for the bridge; unrelated installs shouldn't get a new M3U/DVR-push
                # option they never asked for.
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN fc_player_bridge_ah4c_enabled BOOLEAN NOT NULL DEFAULT 0"))
            if "fc_player_bridge_hdmi_enabled" not in cols:
                # HDMI Capture used to be implied by a saved capture stream URL. Keep it
                # on for every install that has one (in the DB or via the env var), so
                # an upgrade never drops a working HDMI bridge; off for everyone else.
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN fc_player_bridge_hdmi_enabled BOOLEAN NOT NULL DEFAULT 0"))
                if (os.environ.get("FC_PLAYER_BRIDGE_ENCODER_URL") or "").strip().rstrip("/"):
                    conn.execute(text("UPDATE app_settings SET fc_player_bridge_hdmi_enabled = 1"))
                else:
                    conn.execute(text(
                        "UPDATE app_settings SET fc_player_bridge_hdmi_enabled = 1 "
                        "WHERE TRIM(COALESCE(fc_player_bridge_encoder_url, '')) != ''"
                    ))
            if "fc_player_bridge_ah4c_url" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN fc_player_bridge_ah4c_url TEXT"))
            if "ah4c_capture_fallover" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN ah4c_capture_fallover BOOLEAN NOT NULL DEFAULT 1"))
            if "fc_player_device_settings_backup" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN fc_player_device_settings_backup TEXT"))
            if "debug_logging_enabled" not in cols:
                # Default off — meant to be flipped on briefly while reproducing a
                # specific issue (see app/debug_flag.py), not left running.
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN debug_logging_enabled BOOLEAN NOT NULL DEFAULT 0"))
            if "admin_username" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN admin_username TEXT"))
            if "admin_password_hash" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN admin_password_hash TEXT"))
            if "lite_mode" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN lite_mode BOOLEAN NOT NULL DEFAULT 0"))
            _ensure_app_settings_row(conn)
            if fresh_install:
                conn.execute(text("UPDATE app_settings SET lite_mode = 1 WHERE id = 1"))
            if "whats_new_seen_at" not in cols:
                conn.execute(text("ALTER TABLE app_settings ADD COLUMN whats_new_seen_at DATETIME"))
            # Baseline for "Since you last looked": the first boot that has the
            # column starts the clock, so an upgrade doesn't report every
            # existing source/channel as new. Fresh installs are re-baselined in
            # seed_sources(), after their sources are first inserted.
            conn.execute(text(
                "UPDATE app_settings SET whats_new_seen_at = CURRENT_TIMESTAMP "
                "WHERE id = 1 AND whats_new_seen_at IS NULL"
            ))

        if "sources" in tables:
            src_cols = {
                row[1]
                for row in conn.execute(text("PRAGMA table_info(sources)"))
            }
            if "last_audited_at" not in src_cols:
                conn.execute(text(
                    "ALTER TABLE sources ADD COLUMN last_audited_at DATETIME"
                ))
            if "scrape_cron" not in src_cols:
                conn.execute(text(
                    "ALTER TABLE sources ADD COLUMN scrape_cron TEXT"
                ))
            if "last_channel_fetch_at" not in src_cols:
                # Gates the channel_refresh_hours skip independently of last_scraped_at
                # (which EPG-only runs bump every interval). NULL on existing installs
                # forces one full fetch_channels() on the next scrape, then self-heals.
                conn.execute(text(
                    "ALTER TABLE sources ADD COLUMN last_channel_fetch_at DATETIME"
                ))
            if "last_epg_success_at" not in src_cols:
                # Stamped only when the EPG phase commits programs successfully.
                # last_scraped_at is bumped right after the channel commit (before
                # EPG runs), so a channels-OK / EPG-failed run looks like a full
                # success. This distinct clock lets the staleness canary detect EPG
                # that has silently stopped advancing while channels keep refreshing.
                # NULL on existing installs → next successful EPG run stamps it.
                conn.execute(text(
                    "ALTER TABLE sources ADD COLUMN last_epg_success_at DATETIME"
                ))
            if "gracenote_resync_done" not in src_cols:
                conn.execute(text(
                    "ALTER TABLE sources ADD COLUMN gracenote_resync_done BOOLEAN NOT NULL DEFAULT 0"
                ))
            if "new_channel_policy" not in src_cols:
                # 'inherit' = follow AppSettings.auto_allow_new_channels;
                # 'enabled' = always add new channels enabled;
                # 'review'  = always hold new channels for review.
                # Existing sources default to 'inherit' so behaviour is unchanged.
                conn.execute(text(
                    "ALTER TABLE sources ADD COLUMN new_channel_policy VARCHAR(16) NOT NULL DEFAULT 'inherit'"
                ))
            if "scraper_missing_since" not in src_cols:
                # Stamped by purge_orphaned_sources() the first boot it finds no
                # registered scraper class for this source (module deleted, or a
                # broken import). NULL means "not missing" and clears itself the
                # moment the scraper reappears. A grace period elapses before the
                # source's channels/programs/row are force-deleted, so a transient
                # import failure (bad deploy, missing dep) doesn't nuke real data.
                conn.execute(text(
                    "ALTER TABLE sources ADD COLUMN scraper_missing_since DATETIME"
                ))
            if "created_at" not in src_cols:
                # Stamped by seed_sources() when a new scraper's row is first
                # inserted — i.e. when the source reached this install. Existing
                # rows stay NULL ("predates tracking"), never reported as new.
                conn.execute(text(
                    "ALTER TABLE sources ADD COLUMN created_at DATETIME"
                ))

        if "channels" in tables:
            ch_cols = {
                row[1]
                for row in conn.execute(text("PRAGMA table_info(channels)"))
            }
            if "category_override" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN category_override VARCHAR(128)"
                ))
            if "language_override" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN language_override VARCHAR(16)"
                ))
            if "tags" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN tags TEXT"
                ))
            if "playlist_group" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN playlist_group TEXT"
                ))
            if "is_duplicate" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN is_duplicate BOOLEAN NOT NULL DEFAULT 0"
                ))
            if "requires_drm_bridge" not in ch_cols:
                # Channel is DRM (e.g. Roku FairPlay) but a DRM-capable source can serve a
                # browser-decryptable variant: it stays is_active=True, is excluded from the
                # standard feed (unplayable on normal clients) and bridged in the PrismCast feed.
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN requires_drm_bridge BOOLEAN NOT NULL DEFAULT 0"
                ))
            if "last_seen_at" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN last_seen_at DATETIME"
                ))
            if "missed_scrapes" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN missed_scrapes INTEGER NOT NULL DEFAULT 0"
                ))
            if "guide_key" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN guide_key TEXT"
                ))
            if "number_pinned" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN number_pinned BOOLEAN NOT NULL DEFAULT 0"
                ))
            if "provider_number" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN provider_number TEXT"
                ))
            if "pinned_chno" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN pinned_chno TEXT"
                ))
            if "gracenote_locked" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN gracenote_locked BOOLEAN NOT NULL DEFAULT 0"
                ))
            if "gracenote_mode" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN gracenote_mode TEXT NOT NULL DEFAULT 'auto'"
                ))
            if "logo_url_pinned" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN logo_url_pinned BOOLEAN NOT NULL DEFAULT 0"
                ))
            if "description" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN description TEXT"
                ))
            if "custom_headers" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN custom_headers JSON"
                ))
            if "proxy_segments" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN proxy_segments BOOLEAN NOT NULL DEFAULT 0"
                ))
            if "page_url" not in ch_cols:
                conn.execute(text("ALTER TABLE channels ADD COLUMN page_url TEXT"))
            if "redetect_on_play" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN redetect_on_play BOOLEAN NOT NULL DEFAULT 0"
                ))
            if "guide_block_minutes" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN guide_block_minutes INTEGER"
                ))
            # Placeholder-guide title/art a playlist declares per channel
            # (tvc-guide-title / tvc-guide-art).
            if "guide_title" not in ch_cols:
                conn.execute(text("ALTER TABLE channels ADD COLUMN guide_title TEXT"))
            if "guide_art" not in ch_cols:
                conn.execute(text("ALTER TABLE channels ADD COLUMN guide_art TEXT"))
            # A playlist channel pointed at one of its playlist's additional
            # guides (app/scrapers/playlist.py), and that guide's channel id.
            if "guide_extra" not in ch_cols:
                conn.execute(text("ALTER TABLE channels ADD COLUMN guide_extra INTEGER"))
            if "guide_extra_id" not in ch_cols:
                conn.execute(text("ALTER TABLE channels ADD COLUMN guide_extra_id TEXT"))
            if "scrape_pinned" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN scrape_pinned BOOLEAN NOT NULL DEFAULT 0"
                ))
            if "went_inactive_at" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN went_inactive_at DATETIME"
                ))
                conn.execute(text(
                    "UPDATE channels SET went_inactive_at = last_seen_at "
                    "WHERE is_active = 0 AND last_seen_at IS NOT NULL"
                ))
            if "retire_at" not in ch_cols:
                conn.execute(text("ALTER TABLE channels ADD COLUMN retire_at DATETIME"))
            if "delete_at" not in ch_cols:
                conn.execute(text("ALTER TABLE channels ADD COLUMN delete_at DATETIME"))
            # Event sport/league; existing event channels fill in on their next scrape.
            if "sport" not in ch_cols:
                conn.execute(text("ALTER TABLE channels ADD COLUMN sport VARCHAR(64)"))
            if "league" not in ch_cols:
                conn.execute(text("ALTER TABLE channels ADD COLUMN league VARCHAR(128)"))
            if "returned_at" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN returned_at DATETIME"
                ))
            if "user_note" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN user_note TEXT"
                ))
            if "identity_changed_at" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN identity_changed_at DATETIME"
                ))
            if "previous_name" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN previous_name VARCHAR(256)"
                ))
            if "previous_gracenote_id" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN previous_gracenote_id VARCHAR(32)"
                ))
            if "content_swap_count" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN content_swap_count INTEGER NOT NULL DEFAULT 0"
                ))
            if "review_state" not in ch_cols:
                # 'approved' = reviewed/auto-allowed and eligible for output;
                # 'pending'  = newly discovered, held out of all feeds until reviewed.
                # Existing channels are all 'approved' so nothing disappears on upgrade.
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN review_state VARCHAR(16) NOT NULL DEFAULT 'approved'"
                ))
            if "user_disabled" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN user_disabled BOOLEAN NOT NULL DEFAULT 0"
                ))
                # Off, still live upstream, reviewed and with no reason: only the
                # user leaves a channel like that.
                conn.execute(text(
                    "UPDATE channels SET user_disabled = 1 WHERE is_enabled = 0 "
                    "AND is_active = 1 AND disable_reason IS NULL AND review_state = 'approved'"
                ))
            # One-time repair for installs that already had user_disabled: until
            # 7ca28dbb, "keep disabled" at review left a channel off without the
            # mark, so automatic recovery could turn it on later. Every automatic
            # disable records a reason and review holds are 'pending', so off with
            # no reason is still only the user's doing. Inactive rows count too: a
            # channel the user turned off keeps that choice when it comes back.
            _udr = conn.execute(text(
                "SELECT user_disabled_repair_done FROM app_settings WHERE id = 1"
            )).fetchone() if "app_settings" in tables else None
            if _udr is not None and not _udr[0]:
                _udr_marked = conn.execute(text(
                    "UPDATE channels SET user_disabled = 1 WHERE user_disabled = 0 AND is_enabled = 0 "
                    "AND disable_reason IS NULL AND review_state = 'approved'"
                )).rowcount
                _mark_migration_done(conn, "user_disabled_repair_done")
                if _udr_marked:
                    logger.info("Marked %d channel(s) turned off by the user as user-disabled", _udr_marked)
            if "first_seen_at" not in ch_cols:
                conn.execute(text(
                    "ALTER TABLE channels ADD COLUMN first_seen_at DATETIME"
                ))
                # Backfill: treat existing rows' created_at as their first-seen time so
                # any future "new in last N days" filtering has sane history.
                conn.execute(text(
                    "UPDATE channels SET first_seen_at = COALESCE(created_at, CURRENT_TIMESTAMP) "
                    "WHERE first_seen_at IS NULL"
                ))
            conn.execute(text(
                "UPDATE channels SET went_inactive_at = last_seen_at "
                "WHERE is_active = 0 AND last_seen_at IS NOT NULL AND went_inactive_at IS NULL"
            ))
            conn.execute(text(
                "UPDATE channels SET missed_scrapes = 0 WHERE missed_scrapes IS NULL"
            ))
            conn.execute(text(
                "UPDATE channels SET gracenote_locked = 0 WHERE gracenote_locked IS NULL"
            ))
            # Backfill the user/scraper flag columns. The oldest installs created these
            # as nullable (create_all before they gained nullable=False) and schema.py
            # never ALTERed them, so a stray NULL is possible — and a NULL is_enabled /
            # is_active reads as falsy, silently dropping the channel from M3U/EPG.
            # No-op on any install that never had NULLs.
            conn.execute(text(
                "UPDATE channels SET is_enabled = 1 WHERE is_enabled IS NULL"
            ))
            conn.execute(text(
                "UPDATE channels SET is_active = 1 WHERE is_active IS NULL"
            ))
            conn.execute(text(
                "UPDATE channels SET is_duplicate = 0 WHERE is_duplicate IS NULL"
            ))
            conn.execute(text(
                "UPDATE channels SET gracenote_mode = 'manual' "
                "WHERE gracenote_locked = 1 AND gracenote_id IS NOT NULL AND TRIM(gracenote_id) != ''"
            ))
            conn.execute(text(
                "UPDATE channels SET gracenote_mode = 'off' "
                "WHERE (gracenote_id IS NULL OR TRIM(gracenote_id) = '') "
                "AND gracenote_mode IS NULL"
            ))
            conn.execute(text(
                "UPDATE channels SET gracenote_mode = 'auto' "
                "WHERE gracenote_mode IS NULL OR TRIM(gracenote_mode) = ''"
            ))
            conn.execute(text(
                "UPDATE channels "
                "SET last_seen_at = COALESCE(updated_at, created_at, CURRENT_TIMESTAMP) "
                "WHERE is_active = 1 AND last_seen_at IS NULL"
            ))

        # Migrations 011 and 012 are retired — their flags are still set so the
        # columns stay meaningful, but neither does any work any more.
        #   011 set gracenote_mode='off' on channels with no gracenote_id that shared
        #       a name with a channel that had one (undoing the reverted cross-source
        #       name-matching feature, f6d5cd4).
        #   012 cleared gracenote_ids that matched the community CSV and set those
        #       channels to 'off'.
        # Both are long done on any install old enough to have needed them: 012 has
        # been one-time since v2.7.0, and 011 ran on every boot until v4.7.0 gave it
        # a flag. On a fresh install, though, the flags never got recorded (see
        # _ensure_app_settings_row), and 011 only marked itself done once it had
        # found something to change — so both ran against a populated database on
        # the first restart and wiped every community-mapped Gracenote ID (#70).
        # An unflagged install today is far more likely one of those than a
        # pre-v2.7.0 upgrade, so mark both done without running them.
        if "app_settings" in tables:
            _mark_migration_done(conn, "migration_011_done")
            _mark_migration_done(conn, "migration_012_done")

        # Migration 025: collapse legacy bare-UUID Vidaa channel IDs into their
        # region-qualified US: counterparts.  Before multi-region support, channels
        # were stored without a region prefix; each scrape since then has been
        # creating a US:-prefixed twin while the old bare row stagnated inactive.
        if "channels" in tables and "sources" in tables and "app_settings" in tables:
            _m025_done = conn.execute(
                text("SELECT migration_025_done FROM app_settings WHERE id = 1")
            ).fetchone()
            if not _m025_done or not _m025_done[0]:
                conn.execute(text("PRAGMA foreign_keys = ON"))
                vidaa_sources = conn.execute(
                    text("SELECT id FROM sources WHERE name = 'vidaa'")
                ).fetchall()
                _m025_merged = 0
                _m025_renamed = 0
                for (_vsrc_id,) in vidaa_sources:
                    legacy_rows = conn.execute(text(
                        "SELECT id, source_channel_id FROM channels "
                        "WHERE source_id = :sid AND instr(source_channel_id, ':') = 0"
                    ), {"sid": _vsrc_id}).fetchall()
                    for _leg_id, _raw_id in legacy_rows:
                        _prefixed_sid = f"US:{_raw_id}"
                        _twin = conn.execute(text(
                            "SELECT id FROM channels WHERE source_id = :sid AND source_channel_id = :scid"
                        ), {"sid": _vsrc_id, "scid": _prefixed_sid}).fetchone()
                        if _twin and _twin[0] != _leg_id:
                            _twin_id = _twin[0]
                            # Merge user-set fields from the legacy row into the live twin,
                            # then repoint any programs and delete the stale bare-UUID row.
                            _leg = conn.execute(text(
                                "SELECT number, number_pinned, gracenote_id, gracenote_locked,"
                                "       gracenote_mode, is_enabled, missed_scrapes"
                                " FROM channels WHERE id = :lid"
                            ), {"lid": _leg_id}).fetchone()
                            if _leg:
                                conn.execute(text(
                                    "UPDATE channels SET"
                                    "  number = COALESCE(number, :num),"
                                    "  number_pinned = COALESCE(number_pinned, 0) OR COALESCE(:np, 0),"
                                    "  gracenote_id = COALESCE(NULLIF(gracenote_id,''), :gid),"
                                    "  gracenote_locked = COALESCE(gracenote_locked,0) OR COALESCE(:gl,0),"
                                    "  gracenote_mode = COALESCE(NULLIF(gracenote_mode,''), :gm),"
                                    "  is_enabled = COALESCE(is_enabled, 0) OR COALESCE(:en, 0),"
                                    "  missed_scrapes = MIN(COALESCE(missed_scrapes,0), COALESCE(:ms,0))"
                                    " WHERE id = :tid"
                                ), {
                                    "num": _leg[0], "np": _leg[1], "gid": _leg[2],
                                    "gl": _leg[3], "gm": _leg[4], "en": _leg[5],
                                    "ms": _leg[6], "tid": _twin_id,
                                })
                            conn.execute(text(
                                "UPDATE programs SET channel_id = :tid WHERE channel_id = :lid"
                            ), {"tid": _twin_id, "lid": _leg_id})
                            conn.execute(text("DELETE FROM channels WHERE id = :lid"), {"lid": _leg_id})
                            _m025_merged += 1
                        elif not _twin:
                            conn.execute(text(
                                "UPDATE channels SET source_channel_id = :scid WHERE id = :lid"
                            ), {"scid": _prefixed_sid, "lid": _leg_id})
                            _m025_renamed += 1
                if _m025_merged or _m025_renamed:
                    import logging as _logging
                    _logging.getLogger(__name__).info(
                        "Migration 025: merged %d / renamed %d Vidaa channel ID(s)",
                        _m025_merged, _m025_renamed,
                    )
                _mark_migration_done(conn, "migration_025_done")

        if "tvtv_program_cache" in tables:
            tvtv_cols = {
                row[1]
                for row in conn.execute(text("PRAGMA table_info(tvtv_program_cache)"))
            }
            if "subtitle" not in tvtv_cols:
                conn.execute(text(
                    "ALTER TABLE tvtv_program_cache ADD COLUMN subtitle VARCHAR(512)"
                ))
            # Which guide provider wrote the airing (app/guide_cache.py).
            if "source" not in tvtv_cols:
                conn.execute(text(
                    "ALTER TABLE tvtv_program_cache ADD COLUMN source VARCHAR(16)"
                ))

        # tms_programs: provider-neutral details per TMS program id
        # (models.TmsProgram, written by app/guide_cache.py).
        if "tms_programs" not in tables:
            conn.execute(text(
                "CREATE TABLE IF NOT EXISTS tms_programs ("
                " program_id VARCHAR(32) PRIMARY KEY,"
                " title VARCHAR(512),"
                " episode_title VARCHAR(512),"
                " season INTEGER,"
                " episode INTEGER,"
                " description TEXT,"
                " rating VARCHAR(32),"
                " release_year INTEGER,"
                " series_id VARCHAR(32),"
                " image VARCHAR(256),"
                " source VARCHAR(16),"
                " last_seen DATETIME,"
                " detail_checked_at DATETIME"
                ")"
            ))
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_tms_programs_last_seen"
                " ON tms_programs (last_seen)"
            ))
            tables.add("tms_programs")

        # guide_stations: the stations the guide cache keeps (models.GuideStation).
        if "guide_stations" not in tables:
            conn.execute(text(
                "CREATE TABLE IF NOT EXISTS guide_stations ("
                " station_id VARCHAR(32) PRIMARY KEY,"
                " source VARCHAR(64),"
                " name VARCHAR(128),"
                " pinned BOOLEAN NOT NULL DEFAULT 0,"
                " first_needed DATETIME,"
                " last_needed DATETIME"
                ")"
            ))
            tables.add("guide_stations")

        if "programs" in tables:
            program_cols = {
                row[1]
                for row in conn.execute(text("PRAGMA table_info(programs)"))
            }
            if "original_air_date" not in program_cols:
                conn.execute(text(
                    "ALTER TABLE programs ADD COLUMN original_air_date DATE"
                ))
            if "is_live" not in program_cols:
                conn.execute(text(
                    "ALTER TABLE programs ADD COLUMN is_live BOOLEAN"
                ))
            if "program_type" not in program_cols:
                conn.execute(text(
                    "ALTER TABLE programs ADD COLUMN program_type VARCHAR(16)"
                ))
            if "series_id" not in program_cols:
                conn.execute(text(
                    "ALTER TABLE programs ADD COLUMN series_id VARCHAR(64)"
                ))
            if "episode_id" not in program_cols:
                conn.execute(text(
                    "ALTER TABLE programs ADD COLUMN episode_id VARCHAR(64)"
                ))
            existing_indexes = {
                row[1]
                for row in conn.execute(text("PRAGMA index_list(programs)"))
            }
            if "idx_programs_end_time" not in existing_indexes:
                conn.execute(text(
                    "CREATE INDEX idx_programs_end_time ON programs (end_time)"
                ))
            if "idx_programs_channel_end_start" not in existing_indexes:
                conn.execute(text(
                    "CREATE INDEX idx_programs_channel_end_start"
                    " ON programs (channel_id, end_time, start_time)"
                ))

        # Normalize the one hyphenated internal source id to snake_case so
        # source naming stays consistent across code paths and fresh installs.
        # Older installs may have both names present due to alias seeding, so
        # merge rows first to avoid violating the unique constraint.
        _merge_source_name(conn, "amazon-prime-free", "amazon_prime_free")

        # Adult Swim, Bally Sports Live and Hallmark became Free Networks networks.
        if "channels" in tables and "sources" in tables:
            _fold_into_free_networks(conn)
            # Networks added after 6.5.0 start out off on installs already using them.
            from .network_choices import seed_known_networks
            seed_known_networks(conn)

        # Backfill stream_type='dash' for existing Amazon Prime Free channels
        # so the Shaka player is selected in the preview panel without a re-scrape.
        if "channels" in tables and "sources" in tables:
            conn.execute(text(
                "UPDATE channels SET stream_type = 'dash' "
                "WHERE (stream_type IS NULL OR stream_type = 'hls') "
                "AND source_id IN (SELECT id FROM sources WHERE name = 'amazon_prime_free')"
            ))

        feed_rows = conn.execute(text("SELECT id, filters FROM feeds")).fetchall()
        for feed_id, raw_filters in feed_rows:
            if not raw_filters:
                continue
            try:
                import json
                filters = json.loads(raw_filters) if isinstance(raw_filters, str) else raw_filters
            except Exception:
                continue
            if not isinstance(filters, dict):
                continue
            sources = filters.get("sources")
            if not isinstance(sources, list) or "amazon-prime-free" not in sources:
                continue
            filters["sources"] = [
                "amazon_prime_free" if value == "amazon-prime-free" else value
                for value in sources
            ]
            conn.execute(
                text("UPDATE feeds SET filters = :filters WHERE id = :feed_id"),
                {"filters": json.dumps(filters), "feed_id": feed_id},
            )

        existing_slugs = {
            row[0]
            for row in conn.execute(text("SELECT slug FROM feeds"))
        }
        for feed in _DEFAULT_FEEDS:
            if feed["slug"] in existing_slugs:
                continue
            conn.execute(
                text(
                    "INSERT INTO feeds "
                    "(slug, name, description, filters, chnum_start, is_enabled) "
                    "VALUES (:slug, :name, :description, :filters, :chnum_start, :is_enabled)"
                ),
                feed,
            )

        # Plex compound channel ID migration.
        # Plex channel IDs have the format "{server_id}-{channel_id}" where the
        # server prefix rotates when Plex migrates infrastructure.  The stable
        # identifier is the channel part (= gridKey).  This block normalises all
        # source_channel_id / stream_url values to the channel part and removes
        # duplicate channel rows that arose from a prefix rotation.
        # Fast-exit: if no plex channels with a hyphenated ID exist, there is
        # nothing to do (idempotent on every subsequent boot).
        if "channels" in tables and "sources" in tables:
            _plex_src = conn.execute(
                text("SELECT id FROM sources WHERE name = 'plex' LIMIT 1")
            ).fetchone()
            if _plex_src:
                _plex_src_id = _plex_src[0]
                _has_compound = conn.execute(text(
                    "SELECT 1 FROM channels "
                    "WHERE source_id = :sid AND instr(source_channel_id, '-') > 0 LIMIT 1"
                ), {"sid": _plex_src_id}).fetchone()
                if _has_compound:
                    import re as _plex_re
                    _PLEX_CID_RE = _plex_re.compile(r'^[0-9a-f]{24}-([0-9a-f]{24})$')

                    _plex_rows = conn.execute(text(
                        "SELECT id, source_channel_id, guide_key "
                        "FROM channels WHERE source_id = :sid"
                    ), {"sid": _plex_src_id}).fetchall()

                    from collections import defaultdict as _dd
                    _by_part: dict = _dd(list)
                    for _ch_id, _scid, _gk in _plex_rows:
                        _m = _PLEX_CID_RE.match(_scid or '')
                        _part = _gk or (_m.group(1) if _m else _scid)
                        if _part:
                            _by_part[_part].append(_ch_id)

                    _deduped = 0
                    _normalized = 0
                    for _part, _cids in _by_part.items():
                        _cids.sort()          # lowest id = oldest row = has programs
                        _winner = _cids[0]
                        # Grab the newest loser's stream_url — it carries the current
                        # server prefix which the Plex play API requires.
                        _newest_loser_url = None
                        for _loser in _cids[1:]:
                            _loser_row = conn.execute(text(
                                "SELECT stream_url FROM channels WHERE id = :l"
                            ), {"l": _loser}).fetchone()
                            if _loser_row and _loser_row[0]:
                                _newest_loser_url = _loser_row[0]
                            conn.execute(text(
                                "UPDATE programs SET channel_id = :w WHERE channel_id = :l"
                            ), {"w": _winner, "l": _loser})
                            conn.execute(text(
                                "DELETE FROM feed_channel_numbers WHERE channel_id = :l"
                            ), {"l": _loser})
                            conn.execute(text(
                                "DELETE FROM channel_numbers WHERE channel_id = :l"
                            ), {"l": _loser})
                            conn.execute(text(
                                "DELETE FROM channels WHERE id = :l"
                            ), {"l": _loser})
                            _deduped += 1
                        # Normalize source_channel_id to the stable channel part.
                        # Update stream_url to the newest loser's URL (current server prefix)
                        # if available; otherwise keep stream_url as-is.
                        _update = {"part": _part, "w": _winner}
                        if _newest_loser_url:
                            conn.execute(text(
                                "UPDATE channels "
                                "SET source_channel_id = :part, stream_url = :url "
                                "WHERE id = :w"
                            ), {**_update, "url": _newest_loser_url})
                        else:
                            conn.execute(text(
                                "UPDATE channels SET source_channel_id = :part WHERE id = :w"
                            ), _update)
                        _normalized += 1

                    if _deduped or _normalized:
                        import logging as _log
                        _log.getLogger(__name__).info(
                            "Plex channel ID migration: %d normalized, %d duplicates removed",
                            _normalized, _deduped,
                        )

        # Apply category corrections to all existing channels on startup so
        # upgrading users don't have to wait for a full re-scrape cycle.
        if "channels" in tables:
            from .scrapers.category_utils import category_for_channel
            # LEFT JOIN so channels with a NULL or dangling source_id still get
            # category corrections backfilled (INNER JOIN would silently skip them).
            # Channels with a user-set category_override are excluded — this
            # backfill re-derives the auto category, which would otherwise
            # clobber the override until the next scrape reapplies it.
            rows = conn.execute(text(
                "SELECT c.id, c.name, c.category, s.name "
                "FROM channels c LEFT JOIN sources s ON c.source_id = s.id "
                "WHERE c.category_override IS NULL"
            )).fetchall()
            updates = []
            for row_id, name, cat, source_name in rows:
                new_cat = category_for_channel(name, cat, source_name)
                if new_cat != cat:
                    updates.append((new_cat, row_id))
            if updates:
                conn.execute(
                    text("UPDATE channels SET category = :cat WHERE id = :id"),
                    [{"cat": cat, "id": row_id} for cat, row_id in updates],
                )

        # Spectrum's promo barkers ("Spectrum", "Spectrum1".."Spectrum14" — looped
        # upsell ads, see _PROMO_CALLSIGN_RE in scrapers/spectrum.py) are now
        # excluded at scrape time, but reconcile deliberately keeps excluded rows
        # as inactive forever, so installs that scraped before that need them
        # deleted. callSign isn't stored; these exact names are Spectrum's own
        # (GLOB needs a digit right after, so "Spectrum News/SportsNet" can't match).
        if "channels" in tables:
            promo_ids = [r[0] for r in conn.execute(text(
                "SELECT c.id FROM channels c JOIN sources s ON c.source_id = s.id "
                "WHERE s.name = 'spectrum' "
                "AND (c.name = 'Spectrum' OR c.name GLOB 'Spectrum[0-9]*')"
            )).fetchall()]
            if promo_ids:
                for table in ("programs", "feed_channel_numbers", "channel_numbers"):
                    if table in tables:
                        conn.execute(text(
                            f"DELETE FROM {table} WHERE channel_id IN ({','.join(map(str, promo_ids))})"
                        ))
                conn.execute(text(
                    f"DELETE FROM channels WHERE id IN ({','.join(map(str, promo_ids))})"
                ))
                import logging as _log
                _log.getLogger(__name__).info(
                    "Removed %d Spectrum promo channel(s)", len(promo_ids),
                )

        # Clear known-bad Gracenote IDs (github.com/kineticman/FastChannels/issues/58)
        # from any channel that picked one up via the community CSV. Runs every boot,
        # not gated by a one-time migration flag, since the exclusion list itself can
        # grow over time (it has its own remote refresh, same as the map). Manual/off
        # channels are left untouched — this only reverses auto-mode CSV assignments,
        # matching the issue's scope.
        # channels.gracenote_id has no index, so this is a full table scan regardless —
        # batch the exclusion set into IN(...) clauses (rather than one UPDATE per id)
        # so a boot costs one scan per batch, not one scan per excluded id. Matters
        # because this runs on every single boot indefinitely, and the list is expected
        # to keep growing via its remote refresh.
        if "channels" in tables:
            from .gracenote_map import get_excluded_tmsids
            excluded = sorted(get_excluded_tmsids())
            _EXCLUSION_BATCH = 500
            _cleared = []  # (source, channel name, tmsid) — recorded so the wipe is never silent
            for i in range(0, len(excluded), _EXCLUSION_BATCH):
                batch = excluded[i:i + _EXCLUSION_BATCH]
                placeholders = ",".join(f":t{j}" for j in range(len(batch)))
                params = {f"t{j}": tmsid for j, tmsid in enumerate(batch)}
                _not_manual_or_off = "(gracenote_mode IS NULL OR gracenote_mode NOT IN ('manual', 'off'))"
                if "sources" in tables:
                    _cleared.extend(conn.execute(
                        text(
                            "SELECT s.name, c.name, c.gracenote_id FROM channels c "
                            "JOIN sources s ON s.id = c.source_id "
                            f"WHERE c.gracenote_id IN ({placeholders}) "
                            "AND (c.gracenote_mode IS NULL OR c.gracenote_mode NOT IN ('manual', 'off'))"
                        ),
                        params,
                    ).fetchall())
                conn.execute(
                    text(
                        f"UPDATE channels SET gracenote_id = NULL "
                        f"WHERE gracenote_id IN ({placeholders}) AND {_not_manual_or_off}"
                    ),
                    params,
                )
            if _cleared:
                import collections as _collections
                import logging as _logging
                _by_source = _collections.Counter(row[0] for row in _cleared)
                _logging.getLogger(__name__).warning(
                    "[gracenote-exclusions] boot cleared the Gracenote ID from %d auto-mode "
                    "channel(s) holding a known-bad ID (by source: %s). Examples: %s. "
                    "Restore any you want back via the Gracenote helper (manual IDs are never cleared).",
                    len(_cleared),
                    ", ".join(f"{name}={n}" for name, n in _by_source.most_common()),
                    "; ".join(f"{row[0]}/{row[1]}={row[2]}" for row in _cleared[:8]),
                )

        # Migrate global_chnum_start from AppSettings → default Feed.chnum_start.
        # AppSettings.global_chnum_start is now legacy; the Feed column is authoritative.

        if "app_settings" in tables:
            as_cols = {row[1] for row in conn.execute(text("PRAGMA table_info(app_settings)"))}
            if "global_chnum_start" in as_cols:
                row = conn.execute(
                    text("SELECT global_chnum_start FROM app_settings WHERE id = 1")
                ).fetchone()
                if row and row[0] is not None:
                    default_feed_row = conn.execute(
                        text("SELECT id, chnum_start FROM feeds WHERE slug = 'default' LIMIT 1")
                    ).fetchone()
                    if default_feed_row and default_feed_row[1] is None:
                        conn.execute(
                            text("UPDATE feeds SET chnum_start = :val WHERE id = :fid"),
                            {"val": row[0], "fid": default_feed_row[0]},
                        )
                    conn.execute(
                        text("UPDATE app_settings SET global_chnum_start = NULL WHERE id = 1")
                    )

        # Clear stale state on sources that are never auto-scraped (scrape_interval=0).
        # A force-refresh-all could have stamped last_scraped_at and incremented
        # missed_scrapes on their channels (since fetch_channels returns []), causing
        # a perpetually overdue next-scrape date and false "at risk" channel flags.
        conn.execute(
            text("UPDATE sources SET last_scraped_at = NULL WHERE scrape_interval = 0")
        )
        # cbs_sports carries the local CBS station 24/7 since 2026-10-18; it's
        # shown as "CBS" now. Only the untouched old label is renamed.
        conn.execute(
            text("UPDATE sources SET display_name = 'CBS' WHERE name = 'cbs_sports' AND display_name = 'CBS Sports'")
        )
        # warner_tve is the Turner networks (TNT/TBS/truTV/TCM), separate from
        # the lifestyle/factual "Discovery TVE" source — the two labels were too
        # easy to confuse. The channels are now shown as a muted hint under the
        # name on /admin/sources (ui_networks_hint), so drop the parenthetical
        # that an earlier release crammed into the name. Only that exact
        # auto-set label is reverted, so a user's own rename is left alone.
        conn.execute(
            text("UPDATE sources SET display_name = 'Warner Bros Discovery TVE' "
                 "WHERE name = 'warner_tve' AND display_name = 'Warner Bros Discovery TVE (TNT, TBS, truTV, TCM)'")
        )
        # Discovery TVE moved to the Bolt backend: its channels' guide_key went
        # from a network abbreviation (TLC, SCI, IDS) to the stable numeric id
        # that is already their source_channel_id. Align the stored guide_key so
        # the first post-upgrade scrape doesn't read the format change as a
        # content swap and flag all ~15 channels for Gracenote review (their
        # gracenote_id is unchanged). Exact (new guide_key IS the id) and
        # idempotent.
        conn.execute(
            text("UPDATE channels SET guide_key = source_channel_id "
                 "WHERE source_id IN (SELECT id FROM sources WHERE name = 'discovery_tve') "
                 "AND (guide_key IS NULL OR guide_key <> source_channel_id)")
        )
        # Free Events is all temporary event channels; past an hour, moved
        # start times and new games show up late. Its max_scrape_interval is
        # 60 (2026-12-22); bring down any value saved before the cap.
        conn.execute(
            text("UPDATE sources SET scrape_interval = 60 WHERE name = 'free_events' AND scrape_interval > 60")
        )
        conn.execute(
            text(
                "UPDATE channels SET missed_scrapes = 0"
                " WHERE missed_scrapes > 0"
                " AND source_id IN (SELECT id FROM sources WHERE scrape_interval = 0)"
            )
        )

    # Channel numbers move to channel_numbers once, seeded from what the
    # previous numbering serves. ORM use is safe here: every column above exists.
    # Then the Default feed and the master playlists become one set of
    # numbers, keeping the Default feed's.
    from .chnum import seed_channel_numbers, unify_main_numbers
    if seed_channel_numbers():
        unify_main_numbers()
