"""
Migration 031: reduce bein_connect scrape_interval from 720 to 120 minutes.

beIN now carries match events as temporary channels, so the list has to be
refreshed often enough to pick up new matches and ones running long. Only a
source still at the old 720-minute default is changed.

Safe to re-run.
"""
import sqlite3

DB_PATH = '/data/fastchannels.db'

con = sqlite3.connect(DB_PATH)
cur = con.cursor()

cur.execute("UPDATE sources SET scrape_interval=120 WHERE name='bein_connect' AND scrape_interval=720")
changed = cur.rowcount or 0
con.commit()
con.close()

if changed:
    print(f"Updated bein_connect scrape_interval to 120 minutes ({changed} source(s))")
else:
    print("bein_connect scrape_interval not at the old default - no change made")
