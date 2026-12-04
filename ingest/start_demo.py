"""Replay a frozen demo snapshot through Kafka and load its Spark results into ClickHouse."""

import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import requests
from pyspark.sql import SparkSession, functions as F

from ingest.replay import TRADE_PART
from polygon.cache import EnrichmentCache, LOOKUP_DEFINITION
from polygon.etherscan import CHAIN_ID, normalize_wallet
from spark.analytics import (
    crowd_calibration, enrich_fills, prepare_enrichment, prepare_markets, prepare_trades,
    trade_activity, wallet_ranking,
)
from spark.kafka_replay import materialize_kafka_trades
from spark.snapshot import load_snapshot


DEFAULT_SNAPSHOT = Path("datasets/demo/demo-2026-12-03-soccer")
JSON_OPTIONS = {
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
    "ignoreNullFields": "false",
}


def verify_inputs(snapshot, manifest):
    if manifest["run_id"] != snapshot.name:
        raise ValueError(f"Run ID does not match the snapshot directory {snapshot}")
    for name, metadata in manifest["files"].items():
        with (snapshot / name).open("rb") as source:
            if hashlib.file_digest(source, "sha256").hexdigest() != metadata["sha256"]:
                raise ValueError(f"SHA-256 mismatch for {snapshot / name}")


def seed_mongo(snapshot, manifest):
    name = "wallet_enrichment.jsonl"
    run_id = manifest["run_id"]
    definition = manifest["wallet_enrichment"]["lookup_definition"]
    rows = [json.loads(line) for line in (snapshot / name).read_bytes().splitlines()]
    wallets = {normalize_wallet(row["wallet"]) for row in rows}
    if definition != LOOKUP_DEFINITION or len(wallets) != len(rows) or len(rows) != manifest["files"][name]["rows"]:
        raise ValueError("Frozen MongoDB lookups do not match the manifest or cache identity")
    if any(row["run_id"] != run_id or row["chain_id"] != CHAIN_ID for row in rows):
        raise ValueError("Frozen MongoDB lookups do not match the demo run and chain")

    cache = EnrichmentCache()
    try:
        for row in rows:
            cache.put(row)
        groups = cache.collection.aggregate([
            {"$match": {
                "run_id": run_id, "chain_id": CHAIN_ID, "lookup_definition": definition,
                "wallet": {"$in": sorted(wallets)},
            }},
            {"$group": {"_id": "$lookup_status", "count": {"$sum": 1}}},
        ])
        statuses = {group["_id"]: group["count"] for group in groups}
        if statuses != Counter(row["lookup_status"] for row in rows):
            raise RuntimeError(f"MongoDB lookup statuses for {run_id} do not match the frozen input")
        print(json.dumps({"run_id": run_id, "mongo_rows": len(wallets), "mongo_lookup_statuses": statuses}), flush=True)
    finally:
        cache.close()


def spark_results(spark, snapshot, manifest, bootstrap, topic, work_dir):
    run_id = manifest["run_id"]
    _, rules, raw_markets, _, history, raw_lookups = load_snapshot(spark, snapshot)
    raw = materialize_kafka_trades(spark, bootstrap, topic, run_id, work_dir).cache()
    markets, bad_markets, _ = prepare_markets(raw_markets, run_id, rules, with_quality=True)
    markets = markets.cache()
    clean, bad_trades, _ = prepare_trades(raw, markets, run_id)
    clean = clean.cache()
    lookups, bad_lookups, _ = prepare_enrichment(raw_lookups)
    expected_fills = sum(entry["rows"] for name, entry in manifest["files"].items() if TRADE_PART.fullmatch(name))
    expected_markets = manifest["files"]["markets.jsonl"]["rows"]
    clean_count = clean.count()
    market_count = markets.count()
    if (clean_count, market_count) != (expected_fills, expected_markets):
        raise RuntimeError(
            f"Expected {expected_fills} clean fills and {expected_markets} markets, "
            f"got {clean_count} fills and {market_count} markets"
        )
    if any(frame.take(1) for frame in (bad_markets, bad_trades, bad_lookups)):
        raise RuntimeError("The frozen run produced rejected market, trade or enrichment rows")

    ranking, fills = wallet_ranking(clean, rules)
    observations, bins, summary = crowd_calibration(clean, markets, history, rules=rules, run_id=run_id)
    frames = {
        "wallet_ranking": ranking.join(lookups, ["run_id", "wallet"], "left"),
        "qualifying_fills": enrich_fills(fills, lookups),
        "crowd_observations": observations,
        "calibration_bins": bins,
        "trade_activity": trade_activity(clean, "1 hour"),
        # Publish the summary after its underlying tables.
        "crowd_summary": summary,
    }

    # Stage all six bounded result sets before publishing any rows.
    results = {}
    for table, frame in frames.items():
        lines = frame.select(F.to_json(F.struct(*frame.columns), JSON_OPTIONS).alias("row"))
        results[table] = [row["row"] for row in lines.collect()]
    print(f"Spark read {raw.count()} Kafka rows and retained {clean_count} clean fills", flush=True)
    return results


def clickhouse_query(session, statement, payload=b"", **parameters):
    host = os.environ.get("CH_HOST", "clickhouse")
    port = os.environ.get("CH_PORT", "8123")
    response = session.post(
        f"http://{host}:{port}/",
        params={"query": statement, "date_time_input_format": "best_effort", "mutations_sync": 1, **parameters},
        headers={
            "X-ClickHouse-User": os.environ["CH_USER"],
            "X-ClickHouse-Key": os.environ["CH_PASSWORD"],
        },
        data=payload,
        timeout=(5, 120),
    )
    if not response.ok:
        raise RuntimeError(f"ClickHouse returned HTTP {response.status_code}: {response.text[:500]}")
    return response.text.strip()


def apply_sql(session, path):
    # These repository SQL files use line comments and semicolon-delimited statements.
    sql = "\n".join(line.partition("--")[0] for line in path.read_text(encoding="utf-8").splitlines())
    for statement in map(str.strip, sql.split(";")):
        if statement and statement != "SET mutations_sync = 1":
            clickhouse_query(session, statement)


def load_clickhouse(session, run_id, results):
    apply_sql(session, Path("clickhouse/init/001_fatih_results.sql"))
    legacy_columns = clickhouse_query(session, """
        SELECT count() FROM system.columns
        WHERE database = 'oracle'
          AND table IN ('wallet_ranking', 'qualifying_fills', 'crowd_observations')
          AND (
            (name IN ('earliest_inbound_utc', 'trade_utc', 'close_utc', 'cutoff_utc', 'observation_utc')
              AND type NOT LIKE '%DateTime64(6,%')
            OR (name = 'seconds_since_inbound' AND type != 'Nullable(Float64)')
          )
    """)
    if int(legacy_columns):
        apply_sql(session, Path("clickhouse/migrations/001_enrichment_precision.sql"))

    counts = {}
    for table, lines in results.items():
        if lines:
            clickhouse_query(
                session, f"INSERT INTO oracle.{table} FORMAT JSONEachRow",
                ("\n".join(lines) + "\n").encode("utf-8"),
            )
        count = int(clickhouse_query(
            session, f"SELECT count() FROM oracle.{table} FINAL WHERE run_id = {{run_id:String}}",
            param_run_id=run_id,
        ))
        if count != len(lines):
            raise RuntimeError(f"ClickHouse serves {count} {table} rows for {run_id}, expected {len(lines)}")
        counts[table] = count
    print(json.dumps({"run_id": run_id, "clickhouse_rows": counts}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path, nargs="?", default=DEFAULT_SNAPSHOT)
    snapshot = parser.parse_args().snapshot
    manifest = json.loads((snapshot / "manifest.json").read_bytes())
    verify_inputs(snapshot, manifest)
    if "wallet_enrichment.jsonl" in manifest["files"]:
        seed_mongo(snapshot, manifest)
    else:
        print(f"{manifest['run_id']}: no frozen Polygon lookups; enrichment remains null", flush=True)

    topic = f"trades-{manifest['run_id']}"
    bootstrap = os.environ["KAFKA_BOOTSTRAP"]
    subprocess.run([sys.executable, "-m", "ingest.replay", str(snapshot), "--topic", topic], check=True)
    spark = (
        SparkSession.builder.appName("Oracle of Polygon demo loader")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(f"Spark {spark.version} with Python {sys.version.split()[0]}", flush=True)
    with tempfile.TemporaryDirectory(prefix="oracle-replay-") as work_dir:
        try:
            results = spark_results(spark, snapshot, manifest, bootstrap, topic, Path(work_dir))
        finally:
            spark.stop()
    with requests.Session() as session:
        session.trust_env = False
        load_clickhouse(session, manifest["run_id"], results)


if __name__ == "__main__":
    main()
