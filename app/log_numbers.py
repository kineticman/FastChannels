"""A channel's numbers, for tune log lines."""
import logging

logger = logging.getLogger(__name__)

_LOGGED_FEEDS = 4


def log_numbers(channel) -> str:
    """"; main #1234, My Feed #5263" for a tune's log line. A play URL doesn't
    say which playlist it came from, so list every number the channel goes by.
    Never fails a tune."""
    try:
        from . import chnum
        from .generators.m3u import shown_numbers
        from .models import ChannelNumber, Feed

        def shown(scope, number):
            return shown_numbers([channel], {channel.id: number}, scope)[channel.id]

        rows = dict(ChannelNumber.query
                    .with_entities(ChannelNumber.scope_id, ChannelNumber.number)
                    .filter(ChannelNumber.channel_id == channel.id,
                            ChannelNumber.released_at.is_(None)).all())
        parts = []
        if chnum.MASTER_SCOPE in rows:
            parts.append(f'main #{shown(chnum.MASTER_SCOPE, rows[chnum.MASTER_SCOPE])}')
        feeds = (Feed.query.with_entities(Feed.id, Feed.slug, Feed.name)
                 .filter(Feed.id.in_([s for s in rows if s > 0]), Feed.is_enabled == True)
                 .order_by(Feed.name).all())
        # The Default feed shows the main numbers.
        feeds = [f for f in feeds if f.slug != 'default']
        parts += [f'{f.name} #{shown(f.id, rows[f.id])}' for f in feeds[:_LOGGED_FEEDS]]
        if len(feeds) > _LOGGED_FEEDS:
            parts.append(f'+{len(feeds) - _LOGGED_FEEDS} more feeds')
        return '; ' + ', '.join(parts) if parts else ''
    except Exception:  # noqa: BLE001
        logger.debug('no numbers to log for channel id %s', channel.id, exc_info=True)
        return ''
