from pyspark.sql import Window, functions as F, types as T


MARKET_SCHEMA = T.StructType([
    T.StructField("condition_id", T.StringType()),
    T.StructField("question", T.StringType()),
    T.StructField("scope_tag", T.StringType()),
    T.StructField("yes_token_id", T.StringType()),
    T.StructField("no_token_id", T.StringType()),
    T.StructField("winner_token_id", T.StringType()),
    T.StructField("close_utc", T.TimestampType()),
    T.StructField("resolved_utc", T.TimestampType()),
])

TRADE_SCHEMA = T.StructType([
    T.StructField("record_id", T.StringType()),
    T.StructField("wallet", T.StringType()),
    T.StructField("condition_id", T.StringType()),
    T.StructField("token_id", T.StringType()),
    T.StructField("side", T.StringType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("size", T.DoubleType()),
    T.StructField("trade_utc", T.TimestampType()),
    T.StructField("transaction_hash", T.StringType()),
    T.StructField("is_settlement", T.BooleanType()),  # Optional guard for older mixed inputs.
])

PRICE_SCHEMA = T.StructType([
    T.StructField("record_id", T.StringType()),
    T.StructField("condition_id", T.StringType()),
    T.StructField("token_id", T.StringType()),
    T.StructField("observation_utc", T.TimestampType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("price_source", T.StringType()),
    T.StructField("resolution_seconds", T.LongType()),
    T.StructField("is_settlement", T.BooleanType()),
])


def prepare_markets(markets, run_id):
    """Use the resolved non-crypto snapshot supplied by ingestion."""
    return (
        markets.filter(
            (F.length("condition_id") > 0)
            & (F.length("yes_token_id") > 0)
            & (F.length("no_token_id") > 0)
            & (F.col("yes_token_id") != F.col("no_token_id"))
            & F.col("winner_token_id").isin(F.col("yes_token_id"), F.col("no_token_id"))
            & F.col("close_utc").isNotNull()
            & F.col("resolved_utc").isNotNull()
        )
        .withColumn("run_id", F.lit(run_id))
        .withColumn("cutoff_utc", F.col("close_utc") - F.expr("INTERVAL 24 HOURS"))
    )


def prepare_trades(trades, markets, run_id):
    """Return clean fills, rejected rows, and record IDs seen more than once."""
    trades = (
        trades.withColumn("run_id", F.lit(run_id))
        .withColumn("wallet", F.lower(F.trim("wallet")))
        .withColumn("side", F.upper(F.trim("side")))
    )
    valid = F.coalesce(
        (F.length(F.trim("record_id")) > 0)
        & (F.length("condition_id") > 0)
        & (F.length("token_id") > 0)
        & F.col("wallet").rlike(r"^0x[0-9a-f]{40}$")
        & F.col("side").isin("BUY", "SELL")
        & F.col("price").between(0.0, 1.0)
        & (F.col("size") > 0.0)
        & (F.col("size") < float("inf"))
        & F.col("trade_utc").isNotNull(),
        F.lit(False),
    )
    valid_trades = trades.filter(valid)
    replays = valid_trades.groupBy("run_id", "record_id").count().filter(F.col("count") > 1)

    market_tokens = markets.withColumn("token_id", F.explode(F.array("yes_token_id", "no_token_id")))
    joined = (
        valid_trades.dropDuplicates(["run_id", "record_id"])
        .join(market_tokens, ["run_id", "condition_id", "token_id"], "left")
        .withColumn(
            "reason",
            F.when(F.col("winner_token_id").isNull(), "unmatched_market_token")
            .when(F.col("is_settlement"), "settlement"),
        )
    )
    rejected = trades.filter(~valid).withColumn("reason", F.lit("invalid_trade")).unionByName(
        joined.filter(F.col("reason").isNotNull()).select(*trades.columns, "reason")
    )
    return joined.filter(F.col("reason").isNull()).drop("reason"), rejected, replays


def wallet_ranking(trades):
    fills = (
        trades.filter(
            (F.col("side") == "BUY")
            & (F.col("token_id") == F.col("winner_token_id"))
            & (F.col("price") <= 0.30)
            & (F.col("trade_utc") <= F.col("cutoff_utc"))
        )
        .withColumn("spend", F.col("price") * F.col("size"))
        .select(
            "run_id", "record_id", "wallet", "condition_id", "question", "token_id", "side",
            "price", "size", "spend", "trade_utc", "close_utc", "cutoff_utc", "transaction_hash",
        )
    )
    participation = trades.groupBy("run_id", "wallet").agg(
        F.countDistinct("condition_id").alias("markets_traded")
    )
    ranking = (
        fills.groupBy("run_id", "wallet")
        .agg(
            F.countDistinct("condition_id").alias("qualifying_markets"),
            F.count("*").alias("qualifying_fills"),
            F.sum("spend").alias("qualifying_spend"),
        )
        .join(participation, ["run_id", "wallet"])
        .withColumn("is_repeated", F.col("qualifying_markets") >= 2)
        .orderBy(F.desc("qualifying_markets"), F.desc("qualifying_spend"), "wallet")
    )
    return ranking, fills


def crowd_calibration(trades, markets, prices=None):
    """Use one price source for the run. All three inputs carry the snapshot's run_id."""
    if prices is None:
        candidates = trades.withColumnRenamed("trade_utc", "observation_utc").withColumn(
            "price_source", F.lit("trade")
        )
    else:
        candidates = prices.filter(
            (F.col("price_source") == "prices_history")
            & (F.col("resolution_seconds") > 0)
            & ~F.col("is_settlement")
            & (F.length(F.trim("record_id")) > 0)
            & F.col("price").between(0.0, 1.0)
        ).join(markets, ["run_id", "condition_id"])

    latest = Window.partitionBy("run_id", "condition_id").orderBy(F.desc("observation_utc"), "record_id")
    quotes = (
        candidates.filter(
            (F.col("token_id") == F.col("yes_token_id"))
            & (F.col("observation_utc") >= F.col("cutoff_utc") - F.expr("INTERVAL 24 HOURS"))
            & (F.col("observation_utc") <= F.col("cutoff_utc"))
            & (F.col("observation_utc") < F.col("resolved_utc"))
        )
        .withColumn("quote_order", F.row_number().over(latest))
        .filter(F.col("quote_order") == 1)
        .select(
            "run_id", "condition_id", "record_id", "observation_utc", F.col("price").alias("yes_price"),
            "price_source",
        )
    )
    coverage = (
        markets.join(quotes, ["run_id", "condition_id"], "left")
        .withColumn("actual_yes", F.col("winner_token_id") == F.col("yes_token_id"))
        .withColumn(
            "majority_correct",
            F.when(
                F.abs(F.col("yes_price") - 0.5) > 1e-9,
                (F.col("yes_price") > 0.5) == F.col("actual_yes"),
            ),
        )
    )
    observations = (
        coverage.filter(F.col("yes_price").isNotNull())
        .withColumn("price_bin", F.least(F.floor(F.col("yes_price") * 5), F.lit(4)).cast("int"))
        .select(
            "run_id", "condition_id", "question", "yes_token_id", "winner_token_id", "close_utc",
            "cutoff_utc", "observation_utc", "record_id", "price_source", "yes_price", "actual_yes",
            "majority_correct", "price_bin",
        )
    )
    bins = (
        observations.groupBy("run_id", "price_bin")
        .agg(
            F.count("*").alias("market_count"),
            F.avg("yes_price").alias("mean_yes_price"),
            F.avg(F.col("actual_yes").cast("double")).alias("actual_yes_rate"),
        )
        .withColumn("bin_lower", F.col("price_bin") / 5)
        .withColumn("bin_upper", (F.col("price_bin") + 1) / 5)
        .orderBy("price_bin")
    )
    summary = coverage.groupBy("run_id").agg(
        F.count("*").alias("eligible_markets"),
        F.count("yes_price").alias("observed_markets"),
        (F.count("*") - F.count("yes_price")).alias("missing_or_stale_markets"),
        F.count(F.when(F.abs(F.col("yes_price") - 0.5) <= 1e-9, 1)).alias("majority_ties"),
        F.count("majority_correct").alias("majority_predictions"),
        F.count(F.when(F.col("majority_correct"), 1)).alias("majority_correct_markets"),
        F.avg(F.col("majority_correct").cast("double")).alias("majority_accuracy"),
    )
    return observations, bins, summary
