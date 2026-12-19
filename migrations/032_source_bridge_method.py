"""Migration 032: per-source bridge method and external tuner playlist URL.

Adds the nullable ``sources.bridge_method`` choice used by the Bridge page to
send a source's DRM channels to one method (NULL/'' keeps the old Auto
behaviour), and ``app_settings.external_player_playlist_url`` used by the
combined bridge playlist at /channels.m3u8.

Safe to re-run.
"""
import sqlite3

DB_PATH = "/data/fastchannels.db"

con = sqlite3.connect(DB_PATH)
cur = con.cursor()

source_columns = {row[1] for row in cur.execute("PRAGMA table_info(sources)")}
if "bridge_method" not in source_columns:
    cur.execute("ALTER TABLE sources ADD COLUMN bridge_method VARCHAR(16)")

settings_columns = {row[1] for row in cur.execute("PRAGMA table_info(app_settings)")}
if "external_player_playlist_url" not in settings_columns:
    cur.execute("ALTER TABLE app_settings ADD COLUMN external_player_playlist_url TEXT")

con.commit()
con.close()
print("Migration 032 done — per-source bridge choice is present.")
