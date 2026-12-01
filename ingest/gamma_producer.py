import requests
import os
from dotenv import load_dotenv

r = requests.get("https://gamma-api.polymarket.com/markets",
                params={"closed": "false", "limit": 100})

r.raise_for_status()

data = r.json()

load_dotenv()

print(type(data), len(data))

print(list(data[0].keys()))

markets = []

for m in data:
    if m.get("category") != "Crypto":
        markets.append(m)

print(markets)

#for m in data:
#    print(m)


