from pathlib import Path

from pyspark.sql import functions as F

from spark.analytics import TRADE_SCHEMA


def materialize_kafka_trades(spark, bootstrap_servers, topic, run_id, work_dir):
    """Read available Kafka offsets and return the accumulated trade rows as a batch.

    Use one work_dir per broker, topic and run. Reuse it to resume from the
    checkpoint. Apply prepare_trades to the full batch to deduplicate across
    replays and detect conflicting record IDs.
    """
    work_dir = Path(work_dir).resolve()
    trades_dir = work_dir / "trades"
    trades_dir.mkdir(parents=True, exist_ok=True)

    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("includeHeaders", "true")
        .option("startingOffsets", "earliest")
        .load()
    )
    run_headers = F.filter("headers", lambda header: header["key"] == "run_id")
    matching = messages.filter(
        (F.size(run_headers) == 1)
        & F.exists(run_headers, lambda header: header["value"] == F.lit(run_id.encode("utf-8")))
    )
    trades = matching.select(
        F.from_json(F.col("value").cast("string"), TRADE_SCHEMA, {"timeZone": "UTC"}).alias("trade")
    ).select("trade.*")

    query = (
        trades.writeStream.format("parquet")
        .option("path", trades_dir.as_posix())
        .option("checkpointLocation", (work_dir / "checkpoint").as_posix())
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    return spark.read.schema(TRADE_SCHEMA).parquet(trades_dir.as_posix())
