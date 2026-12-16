"""Display-only corrections to an EC card's Previous value.

Agencies revise the prior period in each new release (Dec 15, 2026: October
PPI revised +0.3% -> +0.1%, core +0.3% -> 0.0%) and the Forex Factory feed
can lag its own website. An override lets the card show the revised prior
without touching anything that scores.

Two guarantees, both structural:
  * The override lives in its own fields (previous_display /
    previous_override). event['previous'] — the only field scoring reads —
    keeps the feed's value, so Actual, Expected, evt_score and the pillar
    are identical with or without an override.
  * An override remembers the feed value it replaced. The moment the feed's
    Previous differs from that, the feed has caught up (or revised again)
    and the override is dropped, so an override can never go stale.
"""


def override_key(title, event_date=''):
    return f"{title}::{event_date}" if event_date else title


def merge_previous_overrides(events, overrides):
    """Attach live overrides to events as display fields.

    Returns (events, expired_keys). Pure: no I/O, mutates only the display
    fields of the event dicts it is given."""
    expired = []
    for event in events:
        event.pop('previous_display', None)
        event.pop('previous_override', None)
        key = override_key(event.get('title', ''), event.get('event_date', ''))
        override = overrides.get(key)
        if not override:
            continue
        if event.get('previous') != override.get('feed_previous'):
            expired.append(key)
            continue
        event['previous_display'] = override.get('value')
        event['previous_override'] = True
    return events, expired
