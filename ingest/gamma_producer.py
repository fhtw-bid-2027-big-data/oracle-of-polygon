import requests
import os
from dotenv import load_dotenv

r = requests.get("https://gamma-api.polymarket.com/markets",
                params={"closed": "true", "limit": 100})

r.raise_for_status()

data = r.json()

load_dotenv()

print(type(data), len(data))

print(data[0])

#for m in data:
#    print(m)


