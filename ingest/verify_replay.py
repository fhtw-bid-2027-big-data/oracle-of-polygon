"""Verify a frozen file read or a checkpointed Kafka read with Peyman's Spark rules."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform

from pyspark.sql import SparkSession, functions as F

from spark.analytics import crowd_calibration, prepare_markets, prepare_trades, trade_activity, wallet_ranking
from spark.kafka_replay import materialize_kafka_trades
from spark.snapshot import load_snapshot


def verify(spark, snapshot, topic, work_dir):
    manifest, rules, raw_markets, raw, history, _ = load_snapshot(spark, snapshot)
    run_id = manifest["run_id"]
    if topic:
        raw = materialize_kafka_trades(spark, os.environ["KAFKA_BOOTSTRAP"], topic, run_id, work_dir)
    raw = raw.cache()
    markets, rejected_markets, _ = prepare_markets(raw_markets, run_id, rules, with_quality=True)
    clean, rejected, replays = prepare_trades(raw, markets, run_id)
    clean = clean.cache()

    ranking, fills = wallet_ranking(clean, rules)
    observations, bins, summary = crowd_calibration(clean, markets, history, rules=rules, run_id=run_id)
    activity = trade_activity(clean, "1 hour").cache()
    activity_totals = activity.agg(F.sum("fill_count"), F.sum("traded_value")).first()
    shared = manifest.get("shared_transaction_source_reread")
    logical_results = {
        "markets": markets.count(),
        "clean_fills": clean.count(),
        "rejected_markets": rejected_markets.count(),
        "rejected_trades": sorted(
            (row.reason, row["count"]) for row in rejected.groupBy("reason").count().collect()
        ),
        "qualifying_wallets": ranking.count(),
        "repeated_wallets": ranking.filter("is_repeated").count(),
        "qualifying_fills": fills.count(),
        "shared_transaction_fills": (
            clean.filter(F.col("record_id").isin(*shared["record_ids"])).count() if shared else None
        ),
        "crowd_summary": summary.first().asDict(),
        "calibration_bins": [row.asDict() for row in bins.collect()],
        "activity_windows": activity.count(),
        "activity_fills": activity_totals[0],
        "activity_value": str(activity_totals[1]),
    }
    digest = hashlib.sha256()
    for frame in (
        ranking, fills.orderBy("record_id"), observations.orderBy("condition_id"), bins, activity,
    ):
        for line in frame.toJSON().toLocalIterator():
            digest.update(line.encode("utf-8") + b"\n")
        digest.update(b"\n")
    return {
        "run_id": run_id,
        "topic": topic,
        "raw_fills": raw.count(),
        "repeated_record_ids": replays.count(),
        "duplicate_rows": replays.agg(F.sum(F.col("count") - 1)).first()[0] or 0,
        "logical_results": logical_results,
        "output_sha256": digest.hexdigest(),
        "runtime": {
            "spark": spark.version,
            "java": spark._jvm.java.lang.System.getProperty("java.version"),
            "scala": spark._jvm.scala.util.Properties.versionNumberString(),
            "python": platform.python_version(),
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("--topic", help="Kafka topic. Omit for a frozen file read.")
    parser.add_argument("--work-dir", type=Path, help="Reuse this directory on a Spark restart.")
    parser.add_argument("--report", type=Path, help="Optional JSON report path")
    args = parser.parse_args()
    if args.topic and (not args.work_dir or not os.environ.get("KAFKA_BOOTSTRAP")):
        parser.error("--topic requires --work-dir and KAFKA_BOOTSTRAP")

    spark = (
        SparkSession.builder.appName("Oracle of Polygon replay verification")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        result = json.dumps(verify(spark, args.snapshot, args.topic, args.work_dir), indent=2)
        if args.report:
            args.report.parent.mkdir(parents=True, exist_ok=True)
            args.report.write_text(result + "\n", encoding="utf-8")
        print(result)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
