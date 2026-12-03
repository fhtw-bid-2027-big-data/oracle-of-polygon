"""Verify the frozen market dimension against Gamma, CLOB and resolution data."""

import json
import re
from datetime import datetime, timezone

GAMMA = "https://gamma-api.polymarket.com/markets"
CLOB = "https://clob.polymarket.com/markets/"
RESOLUTIONS = "https://data-api.polymarket.com/v2/resolutions"


def utc_timestamp(value):
    if not isinstance(value, str) or not re.match(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}", value):
        raise ValueError("Expected a complete source timestamp")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise ValueError("Source timestamp lacks a UTC offset")
    return parsed.astimezone(timezone.utc)


def iso_utc(value):
    return value.isoformat().replace("+00:00", "Z")


def verify_market(source, slug, scope_tags):
    gamma_rows = source(GAMMA, {"closed": "true", "slug": slug})
    exact = [row for row in gamma_rows if row["slug"] == slug and row["closed"] is True]
    if len(exact) != 1:
        raise ValueError("Expected one exact closed Gamma market")
    gamma = exact[0]
    condition = gamma["conditionId"]
    if not isinstance(condition, str) or not re.fullmatch(r"0x[0-9a-f]{64}", condition):
        raise ValueError("Invalid Gamma condition ID")
    outcomes = [outcome.casefold() for outcome in json.loads(gamma["outcomes"])]
    tokens = json.loads(gamma["clobTokenIds"])
    if sorted(outcomes) != ["no", "yes"] or len(tokens) != 2 or not all(
        isinstance(token, str) and token.isascii() and token.isdecimal() for token in tokens
    ) or len(set(tokens)) != 2:
        raise ValueError("Expected two distinct Yes and No tokens")

    clob = source(CLOB + condition, {})
    tags = clob.get("tags") or []
    labels = {tag.casefold() for tag in tags}
    category = (gamma.get("category") or "").casefold()
    if labels & {"crypto", "cryptocurrency", "cryptocurrencies"} or category == "crypto":
        raise ValueError("Crypto scope")
    if not labels.intersection(scope_tags):
        raise ValueError("Missing a selected non-crypto CLOB tag")
    if (clob["condition_id"] != condition or clob.get("closed") is not True
            or clob.get("accepting_orders") is not False or gamma.get("acceptingOrders") is not False):
        raise ValueError("Gamma and CLOB closure state is inconsistent")
    clob_tokens = clob["tokens"]
    by_outcome = dict(zip(outcomes, tokens))
    if len(clob_tokens) != 2 or {
        row["outcome"].casefold(): row["token_id"] for row in clob_tokens
    } != by_outcome:
        raise ValueError("Gamma and CLOB token mappings differ")
    winners = [row["token_id"] for row in clob_tokens if row.get("winner") is True]
    if len(winners) != 1 or clob.get("is_50_50_outcome") is True:
        raise ValueError("CLOB lacks a single verified winner")

    resolution_rows = source(RESOLUTIONS, {"condition": condition})["data"]
    matching = [row for row in resolution_rows if row.get("condition_id") == condition]
    if len(matching) != 1 or matching[0].get("status") != "resolved":
        raise ValueError("Expected one final resolution for the condition")
    resolution = matching[0]
    payouts = resolution.get("payouts") or []
    if len(payouts) != 2 or any(type(payout) is not int for payout in payouts) or min(payouts) != 0 or max(payouts) <= 0:
        raise ValueError("Resolution lacks a single positive payout")
    winner = tokens[payouts.index(max(payouts))]
    if winner != winners[0]:
        raise ValueError("CLOB winner disagrees with resolution payouts")

    close = utc_timestamp(gamma.get("closedTime"))
    resolved = utc_timestamp(resolution.get("resolved_at"))
    if close > resolved:
        raise ValueError("Gamma closedTime follows the final resolution")
    market = {
        "condition_id": condition,
        "question": gamma["question"],
        "scope_tag": "non_crypto",
        "yes_token_id": by_outcome["yes"],
        "no_token_id": by_outcome["no"],
        "winner_token_id": winner,
        "close_utc": iso_utc(close),
        "resolved_utc": iso_utc(resolved),
    }
    evidence = {
        "gamma_id": gamma["id"],
        "slug": slug,
        "clob_tags": tags,
        "gamma_outcomes_in_order": outcomes,
        "gamma_token_ids_in_order": tokens,
        "clob_winner_token_id": winners[0],
        "close": {
            "field": "Gamma.closedTime",
            "raw": gamma["closedTime"],
            "gamma_closed": gamma["closed"],
            "gamma_accepting_orders": gamma["acceptingOrders"],
            "clob_closed": clob["closed"],
            "clob_accepting_orders": clob["accepting_orders"],
            "scheduled_end_for_reference": gamma.get("endDate"),
        },
        "resolution": {
            key: resolution[key] for key in (
                "status", "payouts", "resolved_at", "resolved_block",
                "resolution_source", "transaction_hash",
            ) if key in resolution
        },
    }
    return market, evidence
