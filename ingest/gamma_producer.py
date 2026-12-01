import requests
import os
from dotenv import load_dotenv
from kafka import KafkaProducer
import json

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

##print(markets)

#for m in data:
#    print(m)


##Kafka Producen

producer = KafkaProducer(
    bootstrap_servers="localhost:9094",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

for market in data:
    producer.send("markets", value=market)

producer.flush()
