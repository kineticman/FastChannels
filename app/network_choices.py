"""Which networks of Free Networks / Free Events an install has been shown.

A network added in a release starts out off on installs already using the
source (#137). The checklist only stores what the user unticked, so
config['known_networks'] records the networks this install has seen: any other
counts as off, and gets a "New" pill, until the user saves the checklist.

known_networks is written by
  - the first start of a release that has it (seed_known_networks);
  - the first scrape of a newly turned-on source, which starts with every
    network on (the scrapers' fetch_channels);
  - saving the source's settings (save_source_config).
Without it, nothing is new.
"""
from __future__ import annotations

import json

KNOWN_KEY = 'known_networks'

# The networks in 6.5.0, the last release that turned new ones on by itself.
# Frozen: never add to these.
_BASELINE = {
    'free_networks': """
        3abn accuweather adultswim aetn aew aljazeera amasian arirang ballysports beond bloomberg bowlingtv
        buzzr cbn cbsnews cgtn cheddar christmasplus cineverse cmc courttv cowboyplus cw docplus dw eplustv6
        ewtn flou freemoviesplus freetv fstv fuse gameandfish glewed globalnews gotraveler hallmark
        heartland hsn i24news jtv kidsflix ksl lx mansa nasa nasaspaceflight newsmax newsnation nexstar nhk
        nrb nwsl ognetwork olympics outside positiv qvc racerselect redbull scripps shift shoplc shout
        sinclair sky speedsport1 sportsgrid sportstv tastemade tbn thedove tna triller trt truetvplus vsin
        yahoo
    """.split(),
    'free_events': """
        bassmaster hudl_aeast hudl_americanriverssportsnetwork hudl_cacc hudl_cascadesportsnetwork
        hudl_ccbltv hudl_cccnetwork hudl_cciw hudl_ciaa hudl_conferencecarolinas hudl_ecc
        hudl_empire8network hudl_fcbl hudl_fciacathletics hudl_gpacnetwork hudl_hoa hudl_littleeast hudl_mac
        hudl_mascac hudl_miaasportsnetwork hudl_miac hudl_midwestconference hudl_ncac hudl_nec hudl_newmac
        hudl_pbc hudl_presidentsathleticconference hudl_psacnetwork hudl_rrsn hudl_siac hudl_sunyac
        hudl_thesunconference hudl_umacsportsnetwork hudl_wiac hudl_wjob hudl_ysccsportsnetwork mltt nasa
        nasaplus nasaspaceflight pwhl redbull_events swac worldathletics wsl
    """.split(),
}
SOURCES = tuple(_BASELINE)


def split_keys(raw) -> set[str]:
    return {k.strip() for k in str(raw or '').split(',') if k.strip()}


def join_keys(keys) -> str:
    return ','.join(sorted(keys))


def new_networks(config: dict | None, all_keys) -> set[str]:
    """The networks in all_keys this install hasn't been shown yet."""
    raw = (config or {}).get(KNOWN_KEY)
    return set() if raw is None else set(all_keys) - split_keys(raw)


def seed_known_networks(conn) -> None:
    """Startup, raw SQL: give an install that already uses a source its first
    known_networks: the 6.5.0 networks, plus any with channels here (they are
    on, so they stay on). A source never used is left alone and starts with
    every network on."""
    from sqlalchemy import text
    for name, baseline in _BASELINE.items():
        row = conn.execute(text("SELECT id, config, last_scraped_at FROM sources WHERE name = :n"),
                           {"n": name}).fetchone()
        if not row:
            continue
        source_id, raw, last_scraped = row
        try:
            cfg = json.loads(raw) if isinstance(raw, str) else dict(raw or {})
        except (TypeError, ValueError):
            continue
        if not isinstance(cfg, dict) or KNOWN_KEY in cfg:
            continue
        have = {r[0] for r in conn.execute(text(
            "SELECT DISTINCT substr(source_channel_id, 1, instr(source_channel_id, '.') - 1) "
            "FROM channels WHERE source_id = :s AND instr(source_channel_id, '.') > 1"), {"s": source_id})}
        if not (last_scraped or have or cfg.get('disabled_networks') or cfg.get('enabled_networks')):
            continue
        cfg[KNOWN_KEY] = join_keys(set(baseline) | have)
        conn.execute(text("UPDATE sources SET config = :c WHERE id = :s"),
                     {"c": json.dumps(cfg), "s": source_id})
