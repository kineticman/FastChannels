"""Group channel rows from different sources into "stations".

Two rows are the same station when their normalised names match or they carry
the same Gracenote ID. Matching chains: A=B by name and B=C by ID puts all three
together. An ID that one source puts on differently named channels is ignored
for that source. Pure functions, no database access.
"""
import re
from collections import Counter


def _match_key(name: str, name_key) -> str:
    """name_key, but "+" counts, and spacing, a leading "The", a trailing "HD"
    and an East marker beside it don't. "West" stays: it is a different feed."""
    s = re.sub(r'\(\s*east\s*\)', ' ', name, flags=re.IGNORECASE)
    key = name_key(s.replace('+', ' plus '))
    key = re.sub(r'^the ', '', key)
    key = re.sub(r' (hd east|east hd|hd)$', '', key)
    return key.replace(' ', '')


def _gracenote_key(row) -> str | None:
    gn = (row.gracenote_id or '').strip()
    # "0" is a placeholder some feeds carry; "off" means the user rejected the ID.
    if not gn or gn == '0' or row.gracenote_mode == 'off':
        return None
    return gn


def group_stations(rows, name_key) -> list[list]:
    """rows need .id, .name, .source_name, .gracenote_id, .gracenote_mode."""
    parent: dict = {}

    def find(node):
        parent.setdefault(node, node)
        while parent[node] != node:
            parent[node] = parent[parent[node]]
            node = parent[node]
        return node

    keys = {row.id: _match_key(row.name or '', name_key) for row in rows}
    names_per_id: dict = {}
    for row in rows:
        if gn := _gracenote_key(row):
            names_per_id.setdefault((row.source_name, gn), set()).add(keys[row.id])

    for row in rows:
        me = ('id', row.id)
        find(me)
        key = keys[row.id]
        if key:
            parent[find(me)] = find(('name', key))
        gn = _gracenote_key(row)
        if gn and len(names_per_id[(row.source_name, gn)]) == 1:
            parent[find(me)] = find(('gn', gn))

    groups: dict = {}
    for row in rows:
        groups.setdefault(find(('id', row.id)), []).append(row)
    return list(groups.values())


def station_name(rows) -> str:
    """The most common name among the copies; shortest, then A-Z, on a tie."""
    counts = Counter((row.name or '').strip() for row in rows)
    return min(counts, key=lambda n: (-counts[n], len(n), n.casefold()))
