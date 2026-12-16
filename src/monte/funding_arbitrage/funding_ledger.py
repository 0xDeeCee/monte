"""Account for published funding settlements on paper positions."""
from decimal import Decimal
import json

from .markets import HOUR
from .settled_history import funding_settlements

EXCHANGE_SETTLEMENT_VENUES = frozenset({"risex", "lighter"})


def fetch_leg_settlements(leg, opened_at, now, market):
    """Fetch a contiguous set of newly published settlements without skipping gaps."""
    previous = leg.confirmed_through
    since = previous if previous is not None else opened_at
    due = previous + (market.interval if market else HOUR) if previous is not None else leg.next_settlement
    if now < due and (previous is not None or not (leg.funding_events or leg.missed_events)):
        return []
    cursor = int(since)
    periods = set()
    while cursor < int(now):
        end = min(cursor + 24 * HOUR, int(now))
        periods.update(funding_settlements(*leg.key, cursor, end))
        cursor = end

    result = []
    for period in sorted(periods):
        if not since < period.end <= now:
            continue
        if period.usd_per_unit is None or not period.start < period.end:
            raise ValueError("invalid published funding settlement")
        if result:
            if period.start != result[-1].end:
                raise ValueError("gap or overlap in published funding settlements")
        else:
            valid_start = period.start == previous if previous is not None else period.start <= opened_at
            if not valid_start:
                raise ValueError("missing first expected funding settlement")
        result.append(period)
    return result


def apply_leg_settlements(database, position, leg, sign, settlements):
    """Reconcile estimates once and then append each published settlement once."""
    if not settlements:
        return []
    legacy = {}
    previous_total = leg.funding_total
    if leg.confirmed_through is None:
        rows = database.execute(
            "SELECT id, data FROM events WHERE id > "
            "(SELECT max(id) FROM events WHERE json_extract(data, '$.type') = 'paper_open') "
            "AND json_extract(data, '$.venue') = ? AND json_extract(data, '$.market_id') = ? "
            "AND json_extract(data, '$.type') IN ('paper_funding', 'funding_quote_missed')", leg.key,
        )
        for event_id, payload in rows:
            event = json.loads(payload)
            legacy[event["settlement"]] = (event_id, event["estimated_cashflow_usd"])
        if legacy.keys() - {period.end for period in settlements}:
            raise ValueError("published history does not yet cover the recorded estimates")
        leg.recent_funding.clear()
        leg.funding_total = Decimal(0)
        leg.funding_events = leg.missed_events = 0

    events = []
    for period in settlements:
        cashflow = position.quantity * period.usd_per_unit * sign
        event = {
            "type": "paper_funding",
            "venue": leg.venue,
            "market_id": leg.market_id,
            "settlement": period.end,
            "funding_source": "exchange_settlement",
            "funding_rate": period.rate,
            "funding_usd_per_unit": period.usd_per_unit,
            "estimated_cashflow_usd": cashflow,
            "subsequent_settlements_missed": 0,
        }
        if period.end in legacy:
            event_id, old_cashflow = legacy[period.end]
            event["previous_estimated_cashflow_usd"] = old_cashflow
            database.execute("UPDATE events SET data = ? WHERE id = ?", (json.dumps(event, default=str), event_id))
        else:
            events.append(event)
        leg.funding_total += cashflow
        leg.funding_events += 1
        leg.recent_funding[period.end] = cashflow
    leg.confirmed_through = settlements[-1].end
    if legacy:
        events.append({
            "type": "paper_funding_reconciled", "venue": leg.venue, "market_id": leg.market_id,
            "replaced_estimates": len(legacy), "previous_funding_usd": previous_total,
            "confirmed_funding_usd": leg.funding_total,
        })
    return events
