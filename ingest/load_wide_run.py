"""Serve an additional frozen run through Kafka, Spark and ClickHouse.

Separate from ingest/start_demo.py, which stays pinned to the verified demo run.
This loader takes any snapshot directory and skips the MongoDB enrichment step,
so cohorts collected without Polygon lookups can still reach Grafana.
"""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

import requests
from pyspark.sql import SparkSession

from ingest import start_demo


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", help="Snapshot directory, for example datasets/demo/wide-2026-12-04-soccer")
    parser.add_argument("--work-dir", default=None, help="Spark checkpoint and parquet directory")
    args = parser.parse_args()

    snapshot = Path(args.snapshot)
    manifest = json.loads((snapshot / "manifest.json").read_bytes())
    run_id = manifest["run_id"]
    topic = f"trades-{snapshot.name}"
    work_dir = Path(args.work_dir or f"data/orlando-spark/{snapshot.name}")

    # start_demo reads its snapshot and topic from module constants.
    start_demo.SNAPSHOT = snapshot
    start_demo.TOPIC = topic

    start_demo.verify_inputs(snapshot, manifest)
    print(f"Verified input hashes for {run_id}", flush=True)

    bootstrap = os.environ["KAFKA_BOOTSTRAP"]
    subprocess.run([sys.executable, "-m", "ingest.replay", str(snapshot), "--topic", topic], check=True)

    spark = (
        SparkSession.builder.appName(f"Oracle of Polygon loader {run_id}")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        results = start_demo.spark_results(spark, manifest, bootstrap, work_dir)
    finally:
        spark.stop()

    with requests.Session() as session:
        start_demo.load_clickhouse(session, run_id, results)


if __name__ == "__main__":
    main()
