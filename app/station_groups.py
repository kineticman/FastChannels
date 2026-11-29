"""Group channel rows from different sources into "stations".

Two rows are the same station when their normalised names match or they carry
the same Gracenote ID. Matching chains: A=B by name and B=C by ID puts all three
together. Pure functions, no database access.
"""
from collections import Counter


def _gracenote_key(row) -> str | None:
    gn = (row.gracenote_id or '').strip()
    # "0" is a placeholder some feeds carry; "off" means the user rejected the ID.
    if not gn or gn == '0' or row.gracenote_mode == 'off':
        return None
    return gn


def group_stations(rows, name_key) -> list[list]:
    """rows need .id, .name, .gracenote_id, .gracenote_mode."""
    parent: dict = {}

    def find(node):
        parent.setdefault(node, node)
        while parent[node] != node:
            parent[node] = parent[parent[node]]
            node = parent[node]
        return node

    for row in rows:
        me = ('id', row.id)
        key = name_key(row.name or '')
        if key:
            parent[find(me)] = find(('name', key))
        gn = _gracenote_key(row)
        if gn:
            parent[find(me)] = find(('gn', gn))

    groups: dict = {}
    for row in rows:
        groups.setdefault(find(('id', row.id)), []).append(row)
    return list(groups.values())


def station_name(rows) -> str:
    """The most common name among the copies; shortest, then A-Z, on a tie."""
    counts = Counter((row.name or '').strip() for row in rows)
    return min(counts, key=lambda n: (-counts[n], len(n), n.casefold()))
