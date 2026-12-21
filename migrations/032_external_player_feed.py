"""Add an optional feed for the external tuner API. Existing installs keep all eligible channels."""
import sqlite3

with sqlite3.connect("/data/fastchannels.db") as con:
    columns = {row[1] for row in con.execute("PRAGMA table_info(app_settings)")}
    if "external_player_feed_slug" not in columns:
        con.execute("ALTER TABLE app_settings ADD COLUMN external_player_feed_slug VARCHAR(64)")
