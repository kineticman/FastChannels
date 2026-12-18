"""Sources folded into Free Networks as networks, and the names they keep.

Adult Swim, Bally Sports Live and Hallmark were sources of their own before
they became Free Networks networks. Their old source name is the network key,
so a moved channel's source_channel_id is "<old source>.<old id>". Everything
a client or a feed could have stored keeps the old identity:

- tvg-id / XMLTV channel id: "<old source>.<old id>", which is just the
  channel's source_channel_id (Channels DVR keys its guide mapping, favorites
  and hidden channels on it).
- /play/<old source>/<old id>.m3u8 URLs still play (url_value_preprocessor in
  app/routes/play.py).
- Feed source filters and source orders: the old name still picks those
  channels, and "free_networks" picks Free Networks' other channels, so every
  saved feed selects exactly what it did (source_clause).
- Community Gracenote rows under the old provider name still match
  (app/gracenote_map.py).

Feeds can also pick any single Free Networks network by its key,
"free_networks:<network key>" (a Free Networks channel's source_channel_id
starts with "<network key>."). A folded source's old name is an alias of its
network key: "adultswim" reads as "free_networks:adultswim", and the feed
editor writes the prefixed form. "free_networks" alone still means Free
Networks without the folded networks, which is what saved feeds were made
with; the editor ticks every network along with it, so a feed made there
gets all of Free Networks. Free Events' networks are picked the same way,
"free_events:<network key>"; it has no folded networks, so "free_events"
alone is all of it.

The channel rows themselves are moved in place by app/schema.py
(_fold_into_free_networks), keeping their ids and so their numbers, locks,
Gracenote IDs, overrides and enabled state.

No ORM at import: app/schema.py imports this before the schema is current.
"""
from __future__ import annotations

HOST = 'free_networks'
# old source name (= network key) -> the name feeds show for it
FOLDED: dict[str, str] = {
    'adultswim': 'Adult Swim',
    'ballysports': 'Bally Sports Live',
    'hallmark': 'Hallmark',
}


def folded_key(source_name: str | None, source_channel_id: str | None) -> str | None:
    """The folded source a channel belongs to, or None."""
    if source_name != HOST or not source_channel_id or '.' not in source_channel_id:
        return None
    key = source_channel_id.split('.', 1)[0]
    return key if key in FOLDED else None


def _names(ch) -> tuple[str | None, str | None]:
    src = getattr(ch, 'source', None)
    return getattr(src, 'name', None), getattr(ch, 'source_channel_id', None)


def output_source_name(ch) -> str | None:
    """The source name a channel goes by in feeds and tvg-ids: the old source
    name for a folded channel, else its source's name."""
    name, scid = _names(ch)
    return folded_key(name, scid) or name


def output_source_display(ch) -> str:
    name, scid = _names(ch)
    key = folded_key(name, scid)
    if key:
        return FOLDED[key]
    src = getattr(ch, 'source', None)
    return getattr(src, 'display_name', None) or name or ''


def tvg_id(ch) -> str:
    name, scid = _names(ch)
    if folded_key(name, scid):
        return scid
    return f'{name}.{scid}'


NETWORK_PREFIX = f'{HOST}:'
# Sources made of networks a feed can pick one by one, as "<host>:<key>"
# (a channel's source_channel_id starts with "<key>."). The bare host name
# picks all of its networks, except Free Networks' folded ones (above).
NETWORK_HOSTS = (HOST, 'free_events')


def network_of(source_name: str | None, source_channel_id: str | None) -> str | None:
    """The network key a Free Networks or Free Events channel comes from, or None."""
    if source_name not in NETWORK_HOSTS or not source_channel_id or '.' not in source_channel_id:
        return None
    return source_channel_id.split('.', 1)[0]


def feed_pick(name: str | None) -> tuple[str, str] | None:
    """(host, network key) a feed source name picks ("<host>:<key>", or a
    folded source's old name), or None for a plain source name."""
    name = str(name or '')
    for host in NETWORK_HOSTS:
        if name.startswith(f'{host}:'):
            key = name[len(host) + 1:]
            return (host, key) if key else None
    return (HOST, name) if name in FOLDED else None


def feed_network(name: str | None) -> str | None:
    """The Free Networks network key a feed source name picks
    ("free_networks:<key>", or a folded source's old name), or None."""
    pick = feed_pick(name)
    return pick[1] if pick and pick[0] == HOST else None


def network_feed_name(key: str, host: str = HOST) -> str:
    return f'{host}:{key}'


def network_display_names(host: str = HOST) -> dict[str, str]:
    """network key -> display name, for every network of a host source."""
    if host == 'free_events':
        from .scrapers.free_events import NETWORKS
    else:
        from .scrapers.free_networks import NETWORKS
    return {n.key: (n.name or n.key) for n in NETWORKS}


def legacy_play_target(source_name: str, channel_id: str) -> tuple[str, str] | None:
    """(source, channel id) an old /play/<folded source>/<id> URL now means."""
    if source_name in FOLDED:
        return HOST, f'{source_name}.{channel_id}'
    return None


def _prefix(keys):
    from sqlalchemy import or_
    from .models import Channel
    return or_(*[Channel.source_channel_id.startswith(f'{k}.', autoescape=True) for k in sorted(keys)])


def source_clause(names):
    """SQL clause for the channels a feed's source names pick: a source's by
    its name ("free_networks" without the folded networks), a network's by
    its feed name (feed_pick). The query must join Source."""
    from sqlalchemy import and_, false, not_, or_
    from .models import Source
    names = {str(n) for n in names or [] if n}
    picks = {p for p in map(feed_pick, names) if p}
    plain = {n for n in names if not feed_pick(n)} - {HOST}
    parts = []
    if plain:
        parts.append(Source.name.in_(plain))
    if HOST in names:
        parts.append(and_(Source.name == HOST, not_(_prefix(FOLDED))))
    for host in NETWORK_HOSTS:
        keys = {k for h, k in picks if h == host}
        if keys:
            parts.append(and_(Source.name == host, _prefix(keys)))
    return or_(*parts) if parts else false()


def exclude_clause(names):
    from sqlalchemy import not_
    return not_(source_clause(names))
