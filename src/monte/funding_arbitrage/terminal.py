"""Render the funding scanner and paper-trading status in a terminal."""
from datetime import datetime

from .markets import VENUES, decimal
from .observations import EVENT_TYPE

VENUE_NAMES = {"hyperliquid": "Hyperliquid", "risex": "RISEx", "lighter": "Lighter"}


def _table(headers, rows, right=()):
    widths = [max(map(len, column)) for column in zip(headers, *rows)]
    lines = []
    for index, row in enumerate((headers, *rows)):
        lines.append("  ".join(
            value.rjust(width) if col in right else value.ljust(width)
            for col, (value, width) in enumerate(zip(row, widths))
        ).rstrip())
        if index == 0:
            lines.append("  ".join("-" * width for width in widths))
    return lines


def _asset_row(asset):
    funding = asset["funding_bps_per_hour"]
    return (
        str(asset["rank"]),
        asset["asset"],
        f'{asset["open_interest_usd"]:,.0f}',
        *(f"{funding[venue]:+.3f}" if venue in funding else "-" for venue in VENUES),
    )


def _position_table(position):
    rows = []
    quantity = position["quantity"]
    for side in ("long", "short"):
        leg = position[side]
        rows.append((
            side.title(), VENUE_NAMES[leg["venue"]], f"{quantity:f}",
            f'{leg["entry_price"]:f}', f'{leg["funding_total"]:+.4f}', str(leg["funding_events"]),
        ))
    return [
        *_table(("Side", "Venue", "Base qty", "Entry price", "Est. funding USD", "Settlements"),
                rows, right=(2, 3, 4, 5)),
        f'Entry fees USD  {position["entry_fees"]:.4f}',
    ]


def render_report(report):
    timestamp = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
    assets = report["top_assets"]
    lines = [f"Funding arbitrage  |  {timestamp}", "", f"Top {len(assets)} assets by OI  |  Funding in bps/hour"]
    if assets:
        lines.extend(_table(
            ("#", "Asset", "OI (USD)", *(VENUE_NAMES[venue] for venue in VENUES)),
            [_asset_row(asset) for asset in assets], right=(0, 2, 3, 4, 5),
        ))
    else:
        lines.append("No eligible assets.")

    position = report.get("paper_position")
    lines.extend(("", "Open paper trades" + (f"  |  {position['asset']}" if position else "")))
    if position:
        lines.extend(_position_table(position))
        if (risk_status := report.get("paper_risk")) is not None:
            risk = position["risk"]
            stop = risk["stop_loss_pct"]
            take = risk["take_profit_pct"]
            limits = " / ".join([f"stop −{stop}%" if stop is not None else "stop off",
                                 f"take profit +{take}%" if take is not None else "take profit off"])
            lines.append(f"Paper margin USD {risk_status['initial_margin_usd']:.2f}  |  {risk['leverage']}×  |  {limits}")
            pnl = risk_status["estimated_close_pnl_usd"]
            if pnl is not None:
                lines.append(f"Combined close P&L USD {pnl:+.4f} ({risk_status['return_on_margin_pct']:+.2f}% of margin)")
            if position["pending_exit"]:
                lines.append("Stop triggered. Waiting for fresh quotes with enough depth on both legs.")
        hours = report["funding_window_hours"]
        funding = report["funding_window_usd"]
        if funding is None:
            lines.append(f"Collecting a full {hours}h funding window before evaluating a funding-based exit.")
        else:
            lines.append(f"Last {hours}h modeled net funding USD {funding:+.4f}.")
        alternative = next((event for event in report["paper_events"] if event["type"] == EVENT_TYPE), None)
        if alternative:
            long_venue = VENUE_NAMES[alternative["alternative_long"]]
            short_venue = VENUE_NAMES[alternative["alternative_short"]]
            lines.append(
                f"Funding watch | {alternative['alternative_asset']} "
                f"long {long_venue} / short {short_venue} "
                f"({alternative['advantage_bps_per_hour']:+.3f} bps/h vs. held); saved for review."
            )
        elif report["venue_errors"]:
            lines.append("Funding watch | Waiting for all selected venue feeds.")
        else:
            lines.append("Funding watch | No higher-funding alternative recorded this poll.")
    elif "paper_position" in report:
        lines.append("No open paper trades.")
    else:
        lines.append("Paper trading is off. Use --paper to view a paper session.")

    for event in report.get("paper_events", ()):
        kind = event["type"]
        if kind == "paper_open":
            lines.append(f"Opened {event['asset']} paper hedge.")
        elif kind == "paper_close":
            reason = event.get("reason", "funding_convergence").replace("_", " ")
            lines.append(
                f"Closed both legs of {event['asset']} paper hedge ({reason}). "
                f"Estimated net P&L USD {event['estimated_net_pnl_usd']:+.4f}."
            )
        elif kind == "paper_funding":
            venue = VENUE_NAMES[event["venue"]]
            lines.append(f"{venue} modeled funding USD {event['estimated_cashflow_usd']:+.4f}.")
        elif kind == "funding_quote_missed":
            lines.append(f"{VENUE_NAMES[event['venue']]} funding quote missed.")

    for label, errors in (("Feed", report["venue_errors"]), ("Book", report.get("book_errors", {}))):
        for key, error in sorted(errors.items()):
            lines.append(f"{label} error  |  {key}  |  {error}")
    return "\n".join(lines)


def render_observations(observations):
    if not observations:
        return "No higher-funding alternatives recorded yet."

    def hedge(row, asset, long, short):
        return f"{row[asset]} {VENUE_NAMES[row[long]]}/{VENUE_NAMES[row[short]]}"

    rows = []
    for row in observations:
        timestamp = datetime.fromtimestamp(row["observed_at"]).astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
        pnl = row["held_close_pnl_usd"]
        rows.append((
            timestamp,
            hedge(row, "held_asset", "held_long", "held_short"),
            hedge(row, "alternative_asset", "alternative_long", "alternative_short"),
            f'{decimal(row["advantage_bps_per_hour"]):+.3f}',
            f"{decimal(pnl):+.4f}" if pnl is not None else "-",
        ))
    headers = ("Observed", "Held (long/short)", "Alternative (long/short)", "Extra bps/h", "Held exit P&L USD")
    return "\n".join(["Recent quoted funding alternatives", "", *_table(headers, rows, right=(3, 4))])
