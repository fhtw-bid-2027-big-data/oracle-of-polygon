import json, os
from datetime import datetime
from kafka import KafkaConsumer

RUN_ID = "demo-2026-12-03"
OUT_DIR = f"datasets/demo/{RUN_ID}"
os.makedirs(OUT_DIR, exist_ok=True)

consumer_markets = KafkaConsumer(
    "markets",
    bootstrap_servers="localhost:9094",
    auto_offset_reset="earliest",
    consumer_timeout_ms=5000,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

markt_liste = []
for msg in consumer_markets:
    m = msg.value
    if not m.get("clobTokenIds"):
        continue
    outcomes = json.loads(m["outcomes"])
    prices = json.loads(m["outcomePrices"])
    clob_ids = json.loads(m["clobTokenIds"])

    winner_idx = None
    for i, p in enumerate(prices):
        if float(p) > 0.99:
            winner_idx = i
            break
    if winner_idx is None:
        continue

    markt_liste.append({
        "condition_id": m["conditionId"],
        "question": m["question"],
        "scope_tag": "non_crypto",
        "yes_token_id": clob_ids[outcomes.index("Yes")],
        "no_token_id": clob_ids[outcomes.index("No")],
        "winner_token_id": clob_ids[winner_idx],
        "close_utc": m.get("endDateIso"),
        "resolved_utc": m.get("updatedAt")
    })

consumer_markets.close()
print(f"{len(markt_liste)} Maerkte aus Kafka")

# Trades aus Kafka lesen
consumer_trades = KafkaConsumer(
    "trades",
    bootstrap_servers="localhost:9094",
    auto_offset_reset="earliest",
    consumer_timeout_ms=5000,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

trade_liste = []
nummer = 0
for msg in consumer_trades:
    t = msg.value
    nummer += 1
    trade_liste.append({
        "record_id": f"{t.get('condition_id', 'unknown')}:{nummer}",
        "condition_id": t.get("condition_id"),
        "token_id": t.get("token_id"),
        "wallet": t.get("proxy_wallet", "").lower(),
        "side": t.get("side", "").upper(),
        "price": t.get("price"),
        "size": t.get("size"),
        "trade_utc": datetime.utcfromtimestamp(t["timestamp"]).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "transaction_hash": t.get("transaction_hash")
    })

consumer_trades.close()
print(f"{len(trade_liste)} Trades aus Kafka")

# Speichern
with open(f"{OUT_DIR}/markets.jsonl", "w") as f:
    for mk in markt_liste:
        f.write(json.dumps(mk) + "\n")

with open(f"{OUT_DIR}/trades.jsonl", "w") as f:
    for tr in trade_liste:
        f.write(json.dumps(tr) + "\n")

print(f"Snapshot gespeichert in {OUT_DIR}/")

# Manifest schreiben
import hashlib

def file_hash(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            h.update(chunk)
    return h.hexdigest()

markets_path = f"{OUT_DIR}/markets.jsonl"
trades_path = f"{OUT_DIR}/trades.jsonl"

manifest = {
    "run_id": RUN_ID,
    "dataset_kind": "real",
    "retrieved_utc": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
    "crowd_price_source": "trade",
    "analysis_rules": {
        "max_buy_price": 0.30,
        "hours_before_close": 24,
        "freshness_hours": 24,
        "repeated_markets": 2
    },
    "selection": {
        "source": "gamma-api.polymarket.com",
        "filter": "closed=true, non-crypto, winner price > 0.99",
        "trade_source": "data-api.polymarket.com/v2/trades"
    },
    "files": {
        "markets.jsonl": {
            "rows": len(markt_liste),
            "sha256": file_hash(markets_path)
        },
        "trades.jsonl": {
            "rows": len(trade_liste),
            "sha256": file_hash(trades_path)
        }
    }
}

with open(f"{OUT_DIR}/manifest.json", "w") as f:
    json.dump(manifest, f, indent=2)

print(f"Manifest geschrieben: {len(markt_liste)} Maerkte, {len(trade_liste)} Trades")