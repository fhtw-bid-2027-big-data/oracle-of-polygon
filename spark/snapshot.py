import json
import re
from pathlib import Path

from pyspark.sql import functions as F

from spark.analytics import (
    AnalysisRules, ENRICHMENT_SCHEMA, MARKET_SCHEMA, PRICE_SCHEMA, TRADE_SCHEMA,
)


def load_snapshot(spark, directory):
    """Return manifest, rules, markets, trades, selected price history and wallet lookups.

    History is None for trade prices, the default in older manifests. Missing enrichment
    yields an empty typed DataFrame.
    """
    directory = Path(directory).resolve()
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    rules = AnalysisRules(**manifest["analysis_rules"])
    price_source = manifest.get("crowd_price_source", "trade")
    if price_source not in ("trade", "prices_history"):
        raise ValueError(f"Unsupported crowd_price_source {price_source!r}")

    def read_rows(stem, schema, *, optional=False, numbered=False):
        basename = stem + (r"(?:-[0-9]+)?" if numbered else "")
        paths = [
            (directory / name).as_posix()
            for name in sorted(manifest["files"])
            if re.fullmatch(basename + r"\.jsonl(?:\.gz)?", name)
        ]
        if paths:
            return spark.read.option("timeZone", "UTC").json(paths, schema=schema)
        if optional:
            return spark.createDataFrame([], schema)
        raise ValueError(f"No {stem} input listed in {directory / 'manifest.json'}")

    markets = read_rows("markets", MARKET_SCHEMA)
    trades = read_rows("trades", TRADE_SCHEMA, numbered=True)
    history = None
    if price_source == "prices_history":
        history = read_rows("prices", PRICE_SCHEMA).withColumn("run_id", F.lit(manifest["run_id"]))
    lookups = read_rows("wallet_enrichment", ENRICHMENT_SCHEMA, optional=True)
    return manifest, rules, markets, trades, history, lookups
