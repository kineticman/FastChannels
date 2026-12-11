"""SQL predicates for exact tags stored as comma-separated channel text."""

from sqlalchemy import and_, func, literal, or_

from .models import Channel
from .scrapers.base import EVENT_CHANNEL_TAG
from .sports import UNKNOWN_SPORT

EVENT_RETIRED_REASON = 'Event ended'
EVENT_MISSING_REASON = 'Event missing from playlist'
EVENT_SCHEDULE_MISSING_REASON = 'Event missing from schedule'
EVENT_FILTERED_REASON = 'Event excluded by filter'
AUTO_EVENT_REASONS = (EVENT_RETIRED_REASON, EVENT_MISSING_REASON,
                      EVENT_SCHEDULE_MISSING_REASON, EVENT_FILTERED_REASON)


def is_event_channel(channel) -> bool:
    return EVENT_CHANNEL_TAG in (channel.tags or '').split(',')


def event_channel_clause():
    tags = literal(',') + func.coalesce(Channel.tags, '') + literal(',')
    return func.instr(tags, f',{EVENT_CHANNEL_TAG},') > 0


def event_filter_clause(value):
    if value == '1':
        return event_channel_clause()
    if value == '0':
        return ~event_channel_clause()
    return None


def sport_filter_clause(sport):
    """The Channels page's Sport filter: one sport, or UNKNOWN_SPORT for the
    events that have none (non-event channels never have a sport)."""
    if sport == UNKNOWN_SPORT:
        return and_(event_channel_clause(), func.coalesce(Channel.sport, '') == '')
    return Channel.sport == sport


def event_sport_clause(sports):
    """A feed's sports narrow its events only: an event matches when its sport
    is one of these, or it has none and UNKNOWN_SPORT is among them. A channel
    that isn't an event is left to the other filters. None when no sport is
    chosen."""
    if not sports:
        return None
    clauses = [~event_channel_clause(), Channel.sport.in_([s for s in sports if s != UNKNOWN_SPORT])]
    if UNKNOWN_SPORT in sports:
        clauses.append(func.coalesce(Channel.sport, '') == '')
    return or_(*clauses)
