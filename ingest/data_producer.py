import requests
from kafka import KafkaProducer
import json

r = requests.get("https://gamma-api.polymarket.com/markets",
                params={"closed": "false", "limit": 100})

r.raise_for_status()

data = r.json()

markets = []

for m in data:
    if m.get("category") != "Crypto":
        markets.append(m)


for m in markets:
    question_id = json.loads(m["clobTokenIds"])
    for cid in question_id:
            r2 = requests.get("https://data-api.polymarket.com/v2/trades",
                        params={"asset_id": cid,"limit": 100})
            r2.raise_for_status()
            result = r2.json()
            trades = result["data"]
            print(m["question"], "hat", len(trades), "Trades")