import os
from typing import Iterable

from pymongo import MongoClient


LOOKUP_DEFINITION = "polygon:chain137:etherscan-v2:tokentx:incoming-usdc-usdt:v1"


def normalize_wallet(wallet: str) -> str:
    return wallet.strip().lower()


class EnrichmentCache:
    def __init__(
        self,
        uri: str | None = None,
        database: str | None = None,
        collection: str = "wallet_enrichment",
    ):
        self.uri = uri or os.getenv("MONGODB_URI", "mongodb://localhost:27017")
        self.database_name = database or os.getenv("MONGODB_DATABASE", "oracle")
        self.collection_name = collection
        self.client = MongoClient(self.uri, serverSelectionTimeoutMS=3000)
        self.collection = self.client[self.database_name][self.collection_name]
        self.collection.create_index(
            [
                ("chain_id", 1),
                ("wallet", 1),
                ("lookup_definition", 1),
            ],
            unique=True,
            name="lookup_identity",
        )

    def get(self, wallet: str) -> dict | None:
        return self.collection.find_one(
            {
                "chain_id": 137,
                "wallet": normalize_wallet(wallet),
                "lookup_definition": LOOKUP_DEFINITION,
            },
            {"_id": 0},
        )

    def put(self, row: dict) -> None:
        document = dict(row)
        document["chain_id"] = 137
        document["wallet"] = normalize_wallet(document["wallet"])
        document["lookup_definition"] = LOOKUP_DEFINITION
        self.collection.replace_one(
            {
                "chain_id": document["chain_id"],
                "wallet": document["wallet"],
                "lookup_definition": LOOKUP_DEFINITION,
            },
            document,
            upsert=True,
        )

    def close(self) -> None:
        self.client.close()
