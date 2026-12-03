"""Read complete per-condition taker feeds and optional Yes price history."""

import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from math import floor

from ingest.gamma_producer import iso_utc, utc_timestamp

TRADES = "https://data-api.polymarket.com/v2/trades"
PRICES = "https://data-api.polymarket.com/v2/prices-history"
PAGE_SIZE = 250


def walk_pages(source, route, params):
    cursor = None
    requested = set()
    while True:
        if cursor in requested:
            raise ValueError("Source repeated a pagination cursor")
        requested.add(cursor)
        query = {**params, "cursor": cursor} if cursor is not None else params
        response = source(route, query)
        rows = response["data"]
        pagination = response["pagination"]
        next_cursor = pagination["next_cursor"]
        has_more = pagination["has_more"]
        if (not isinstance(rows, list) or type(has_more) is not bool
                or has_more != (next_cursor is not None)
                or (next_cursor is not None and (not isinstance(next_cursor, str) or not next_cursor))):
            raise ValueError("Invalid source pagination")
        yield query, rows
        if next_cursor is None:
            return
        cursor = next_cursor


def numeric(value):
    if type(value) not in (int, Decimal) or not Decimal(value).is_finite():
        raise ValueError("Expected a finite source number")
    return value


def event_time(seconds):
    if type(seconds) is not int:
        raise ValueError("Expected integer Unix seconds")
    return iso_utc(datetime.fromtimestamp(seconds, tz=timezone.utc))


def normalize_trade(row, market, ordinal):
    condition = market["condition_id"]
    token = row["token_id"]
    if row["condition_id"] != condition or token not in (market["yes_token_id"], market["no_token_id"]):
        raise ValueError("Unexpected trade condition or token")
    wallet = row["proxy_wallet"].strip().lower()
    side = row["side"].strip().upper()
    price = numeric(row["price"])
    size = numeric(row["size"])
    if not re.fullmatch(r"0x[0-9a-f]{40}", wallet) or side not in ("BUY", "SELL"):
        raise ValueError("Unexpected trade wallet or side")
    if not 0 <= price <= 1 or size <= 0:
        raise ValueError("Trade price or size is out of range")
    tx = row.get("transaction_hash") or None
    if tx is not None and (not isinstance(tx, str) or not re.fullmatch(r"0x[0-9a-fA-F]{64}", tx)):
        raise ValueError("Invalid transaction hash")
    return {
        "record_id": f"{condition}:{ordinal}",
        "condition_id": condition,
        "token_id": token,
        "wallet": wallet,
        "side": side,
        "price": price,
        "size": size,
        "trade_utc": event_time(row["timestamp"]),
        "transaction_hash": tx,
    }


def collect_trades(source, market):
    params = {"condition": market["condition_id"], "taker_only": "true", "limit": PAGE_SIZE}
    trades = []
    pages = []
    close = utc_timestamp(market["close_utc"])
    for query, source_rows in walk_pages(source, TRADES, params):
        start = len(trades) + 1
        for ordinal, row in enumerate(source_rows, start=start):
            trade = normalize_trade(row, market, ordinal)
            if utc_timestamp(trade["trade_utc"]) > close:
                raise ValueError("Observed a taker fill after Gamma closedTime")
            trades.append(trade)
        pages.append((query, len(source_rows)))
    return trades, pages


def check_shared_transaction(fetch, market, trades, pages):
    by_hash = {}
    for trade in trades:
        tx = trade["transaction_hash"]
        if not tx:
            continue
        if tx in by_hash:
            pair = (by_hash[tx], trade)
            break
        by_hash[tx] = trade
    else:
        return None

    pending = {int(row["record_id"].rsplit(":", 1)[1]): row for row in pair}
    start = 1
    for query, page_size in pages:
        end = start + page_size
        page_ordinals = [ordinal for ordinal in pending if start <= ordinal < end]
        if page_ordinals:
            source_rows = fetch(TRADES, query)["data"]
            if len(source_rows) != page_size:
                raise ValueError("Shared-transaction page size changed on source re-read")
            for ordinal in page_ordinals:
                if normalize_trade(source_rows[ordinal - start], market, ordinal) != pending.pop(ordinal):
                    raise ValueError("Shared-transaction sample changed on source re-read")
        start = end
        if not pending:
            return {"transaction_hash": pair[0]["transaction_hash"], "record_ids": [r["record_id"] for r in pair]}
    raise ValueError("Shared-transaction sample is outside the completed pages")


def price_window(market, hours_before_close, freshness_hours):
    cutoff = utc_timestamp(market["close_utc"]) - timedelta(hours=hours_before_close)
    return cutoff - timedelta(hours=freshness_hours), cutoff


def collect_prices(source, market, hours_before_close, freshness_hours):
    start, cutoff = price_window(market, hours_before_close, freshness_hours)
    token = market["yes_token_id"]
    params = {"token_id": token, "start": floor(start.timestamp()), "end": floor(cutoff.timestamp()) + 1}
    prices = {}
    page_count = 0
    for _, source_rows in walk_pages(source, PRICES, params):
        page_count += 1
        for row in source_rows:
            timestamp = row["timestamp"]
            resolution = row["resolution_seconds"]
            price = numeric(row["price"])
            if type(resolution) is not int or resolution < 0 or not 0 <= price <= 1:
                raise ValueError("Invalid price history point")
            key = f"price:{token}:{timestamp}:{resolution}"
            point = {
                "record_id": key,
                "condition_id": market["condition_id"],
                "token_id": token,
                "observation_utc": event_time(timestamp),
                "price": price,
                "resolution_seconds": resolution,
                "price_source": "prices_history",
                "is_settlement": resolution == 0,
            }
            if prices.setdefault(key, point) != point:
                raise ValueError("Conflicting price history observations")
    return list(prices.values()), {
        "pages": page_count,
        "query": params,
        "returned_bucket_seconds": sorted({row["resolution_seconds"] for row in prices.values()}),
    }


def has_timely_yes(rows, market, timestamp_field, hours_before_close, freshness_hours):
    start, cutoff = price_window(market, hours_before_close, freshness_hours)
    resolved = utc_timestamp(market["resolved_utc"])
    for row in rows:
        if row["token_id"] != market["yes_token_id"] or row.get("is_settlement"):
            continue
        observed = utc_timestamp(row[timestamp_field])
        if start <= observed <= cutoff and observed < resolved:
            return True
    return False
