import requests
from kafka import KafkaProducer
import json



r = requests.get("https://gamma-api.polymarket.com/markets",
                params={"closed": "true", "limit": 20, "offset": 2000})

r.raise_for_status()

data = r.json()

markets = []

for m in data:
    if m.get("category") != "Crypto":
        markets.append(m)

producer = KafkaProducer(
    bootstrap_servers="localhost:9094",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

for m in markets:
    if not m.get("clobTokenIds"):
        continue
    outcomes = json.loads(m["outcomes"])
    prices = json.loads(m["outcomePrices"])
    question_id = json.loads(m["clobTokenIds"])
    winner_idx = None
    for i, p in enumerate(prices):
        if float(p) > 0.99:
            winner_idx = i
            break
    if winner_idx is None:
        continue
    winner_token = question_id[winner_idx]
    print(m["question"], "-> Gewinner:", outcomes[winner_idx], "Token:", winner_token)
    alle_trades = []
    for cid in question_id:
            cursor = None
            while True:
                params = {"asset_id": cid,"limit": 1000}
                if cursor:
                     params["cursor"] = cursor
                r2 = requests.get("https://data-api.polymarket.com/v2/trades",
                            params= params)
                r2.raise_for_status()
                result = r2.json()
                trades = result["data"]
                if not trades:
                    break
                alle_trades.extend(trades)
                if len(alle_trades) >= 2000:
                    break
                pag = result["pagination"]
                if not pag.get("has_more"):
                     break
                cursor = pag["next_cursor"]

    wallets = set()

    for t in alle_trades:
            wallets.add(t["proxy_wallet"])




    for trade in alle_trades:
        producer.send("trades", value=trade)

    producer.flush()
        
    print(m["question"], "hat", len(alle_trades), "Trades", len(wallets), "Wallets" )