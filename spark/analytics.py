from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal, localcontext

from pyspark.sql import Window, functions as F, types as T


@dataclass(frozen=True)
class AnalysisRules:
    max_buy_price: float = 0.30
    hours_before_close: int = 24
    freshness_hours: int = 24
    repeated_markets: int = 2

    def __post_init__(self):
        if not 0 <= self.max_buy_price <= 1:
            raise ValueError("max_buy_price must be between 0 and 1")
        if self.hours_before_close < 0 or self.freshness_hours < 0 or self.repeated_markets < 1:
            raise ValueError("Hours must be nonnegative and repeated_markets must be positive")


DEFAULT_RULES = AnalysisRules()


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

ENRICHMENT_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("wallet", T.StringType()),
    T.StructField("chain_id", T.IntegerType()),
    T.StructField("earliest_inbound_utc", T.TimestampType()),
    T.StructField("collateral_contract", T.StringType()),
    T.StructField("evidence_ref", T.StringType()),
    T.StructField("lookup_status", T.StringType()),
])


def _trim(rows, *columns):
    return rows.withColumns({
        name: F.regexp_replace(name, r"(?U)^\s+|\s+$", "") for name in columns
    })


def _record_versions(rows, key):
    """Keep each normalized payload and its multiplicity before checking validity."""
    if rows.isStreaming:
        raise ValueError("Run snapshot quality checks on the complete materialized batch")
    return (
        rows.groupBy(*rows.columns).agg(F.count("*").alias("source_rows"))
        .withColumn("_versions", F.count("*").over(Window.partitionBy("run_id", key)))
    )


def _invalid_reason(key, valid, reason):
    return (
        F.when(F.coalesce(F.length(key), F.lit(0)) == 0, reason)
        .when(F.col("_versions") > 1, f"conflicting_{key}")
        .when(~F.coalesce(valid, F.lit(False)), reason)
    )


def _quality_results(rows, key, input_columns):
    accepted = rows.filter(F.col("reason").isNull())
    rejected = rows.filter(F.col("reason").isNotNull()).select(*input_columns, "reason", "source_rows")
    replays = accepted.filter(F.col("source_rows") > 1).select(
        "run_id", key, F.col("source_rows").alias("count")
    )
    return accepted.drop("reason", "_versions", "source_rows"), rejected, replays


def prepare_markets(markets, run_id, rules=DEFAULT_RULES, *, with_quality=False):
    """One verified row per condition. Request with_quality for rejections and exact replays."""
    markets = _trim(markets, "condition_id", "yes_token_id", "no_token_id", "winner_token_id", "scope_tag")
    markets = markets.withColumn("run_id", F.lit(run_id))
    valid = (
        (F.length("yes_token_id") > 0)
        & (F.length("no_token_id") > 0)
        & (F.col("yes_token_id") != F.col("no_token_id"))
        & F.col("winner_token_id").isin(F.col("yes_token_id"), F.col("no_token_id"))
        & F.col("close_utc").isNotNull()
        & F.col("resolved_utc").isNotNull()
    )
    checked = _record_versions(markets, "condition_id").withColumn(
        "reason", _invalid_reason("condition_id", valid, "invalid_market")
        .when(~F.col("scope_tag").eqNullSafe("non_crypto"), "outside_scope"),
    )
    clean, rejected, replays = _quality_results(checked, "condition_id", markets.columns)
    clean = clean.withColumn("cutoff_utc", F.col("close_utc") - F.lit(timedelta(hours=rules.hours_before_close)))
    return (clean, rejected, replays) if with_quality else clean


def prepare_trades(trades, markets, run_id):
    """Check a bounded snapshot. Rejected payloads carry their raw source_rows count."""
    trades = (
        _trim(trades, "record_id", "condition_id", "token_id", "wallet", "side", "transaction_hash")
        .withColumn("run_id", F.lit(run_id))
        .withColumn("wallet", F.lower("wallet"))
        .withColumn("side", F.upper("side"))
        .withColumn("transaction_hash", F.lower("transaction_hash"))
        .withColumn("is_settlement", F.coalesce("is_settlement", F.lit(False)))
    )
    valid = (
        (F.length("condition_id") > 0)
        & (F.length("token_id") > 0)
        & F.col("wallet").rlike(r"^0x[0-9a-f]{40}$")
        & F.col("side").isin("BUY", "SELL")
        & F.col("price").between(0.0, 1.0)
        & (F.col("size") > 0.0)
        & (F.col("size") < float("inf"))
        & F.col("trade_utc").isNotNull()
    )
    market_tokens = markets.withColumn("token_id", F.explode(F.array("yes_token_id", "no_token_id")))
    joined = (
        _record_versions(trades, "record_id")
        .join(market_tokens, ["run_id", "condition_id", "token_id"], "left")
        .withColumn(
            "reason", _invalid_reason("record_id", valid, "invalid_trade")
            .when(F.col("winner_token_id").isNull(), "unmatched_market_token")
            .when(F.col("is_settlement"), "settlement"),
        )
    )
    return _quality_results(joined, "record_id", trades.columns)


def prepare_prices(prices, markets):
    """Validate all history payloads, including invalid copies of otherwise valid IDs."""
    prices = _trim(prices, "record_id", "condition_id", "token_id", "price_source")
    valid = (
        (F.length("condition_id") > 0)
        & (F.length("token_id") > 0)
        & (F.col("price_source") == "prices_history")
        & F.col("price").between(0.0, 1.0)
        & F.col("observation_utc").isNotNull()
        & (F.col("resolution_seconds") >= 0)
        & (F.col("is_settlement") == (F.col("resolution_seconds") == 0))
    )
    joined = (
        _record_versions(prices, "record_id")
        .join(markets, ["run_id", "condition_id"], "left")
        .withColumn(
            "reason", _invalid_reason("record_id", valid, "invalid_price")
            .when(~F.col("token_id").eqNullSafe(F.col("yes_token_id")), "unmatched_yes_token")
            .when(F.col("is_settlement"), "settlement"),
        )
    )
    return _quality_results(joined, "record_id", prices.columns)


def prepare_enrichment(enrichment):
    """Keep one Polygon lookup per (run_id, normalized wallet), including empty/error statuses."""
    enrichment = _trim(enrichment, "wallet", "collateral_contract", "lookup_status").withColumn(
        "wallet", F.lower("wallet")
    )
    valid = (
        (F.length("run_id") > 0) & F.col("wallet").rlike(r"^0x[0-9a-f]{40}$")
        & (F.col("chain_id") == 137) & (F.length("lookup_status") > 0)
    )
    checked = _record_versions(enrichment, "wallet").withColumn(
        "reason", _invalid_reason("wallet", valid, "invalid_lookup")
    )
    return _quality_results(checked, "wallet", enrichment.columns)


def enrich_fills(fills, lookups):
    """Attach unique lookups from prepare_enrichment; measure age only for a preceding transfer."""
    joined = fills.join(lookups, ["run_id", "wallet"], "left")
    return joined.withColumn("seconds_since_inbound", F.when(
        (F.col("lookup_status") == "ok") & (F.col("earliest_inbound_utc") < F.col("trade_utc")),
        (F.unix_micros("trade_utc") - F.unix_micros("earliest_inbound_utc")) / 1_000_000,
    ))


def enrichment_coverage(shortlist, lookups, *, run_id=None):
    """Count prepared lookup statuses. An explicit run_id also reports an empty shortlist."""
    status = F.col("lookup_status")
    coverage = (
        shortlist.select("run_id", "wallet")
        .join(lookups.select("run_id", "wallet", "lookup_status"), ["run_id", "wallet"], "left")
        .groupBy("run_id")
        .agg(
            F.count("*").alias("requested"),
            F.count_if(status == "ok").alias("matched"),
            F.count_if(status == "empty").alias("empty"),
            F.count_if(status == "incomplete").alias("incomplete"),
            F.count_if(~status.isin("ok", "empty", "incomplete")).alias("failed"),
            F.count_if(status.isNull()).alias("missing"),
        )
    )
    if run_id is None:
        return coverage
    run = shortlist.sparkSession.range(1).select(F.lit(run_id).alias("run_id"))
    return run.join(coverage, "run_id", "left").fillna(0)


@F.udf(T.DecimalType(38, 25))
def _fill_spend(price, size, record_id):
    # Multiply the decimal values of the API numbers before Spark's fixed-point sum.
    # Checking the product allows different input scales without rounding either operand.
    with localcontext() as context:
        context.prec = 38
        amount = Decimal(str(price)) * Decimal(str(size))
        if amount and (amount.adjusted() >= 13 or amount.normalize().as_tuple().exponent < -25):
            raise ValueError(f"Spend for {record_id} exceeds Decimal(38,25)")
        return amount


def wallet_shortlist(trades):
    """Select up to 50 wallets per run from all clean, market-joined fills."""
    order = [F.desc("distinct_markets"), F.desc("observed_traded_value"), F.col("wallet")]
    per_run = Window.partitionBy("run_id").orderBy(*order)
    return (
        trades.withColumn("fill_value", _fill_spend("price", "size", "record_id"))
        .groupBy("run_id", "wallet")
        .agg(
            F.countDistinct("condition_id").alias("distinct_markets"),
            F.coalesce(F.sum("fill_value"), F.raise_error("Observed traded value exceeds Decimal(38,25)"))
            .alias("observed_traded_value"),
        )
        .withColumn("position", F.row_number().over(per_run))
        .filter(F.col("position") <= 50)
        .drop("position")
        .withColumn(
            "selection_reason",
            F.when(F.col("distinct_markets") > 1, "multiple_markets").otherwise("single_market"),
        )
        .orderBy("run_id", *order)
    )


def trade_activity(trades, window_length):
    """Summarize clean, market-joined fills in fixed, non-overlapping UTC windows."""
    return (
        trades.withColumn("fill_value", _fill_spend("price", "size", "record_id"))
        .groupBy("run_id", F.window("trade_utc", window_length).alias("trade_window"))
        .agg(
            F.count("*").alias("fill_count"),
            F.coalesce(F.sum("fill_value"), F.raise_error("Window traded value exceeds Decimal(38,25)"))
            .alias("traded_value"),
        )
        .select(
            "run_id",
            F.col("trade_window.start").alias("window_start_utc"),
            F.col("trade_window.end").alias("window_end_utc"),
            "fill_count", "traded_value",
        )
        .orderBy("run_id", "window_start_utc")
    )


def wallet_ranking(trades, rules=DEFAULT_RULES):
    """Rank the clean, market-joined fills returned by prepare_trades."""
    fills = (
        trades.filter(
            (F.col("side") == "BUY")
            & (F.col("token_id") == F.col("winner_token_id"))
            & (F.col("price") <= rules.max_buy_price)
            & (F.col("trade_utc") <= F.col("cutoff_utc"))
            & (F.col("trade_utc") < F.col("resolved_utc"))
        )
        .withColumn("spend", _fill_spend("price", "size", "record_id"))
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
            F.coalesce(F.sum("spend"), F.raise_error("Wallet spend exceeds Decimal(38,25)")).alias("qualifying_spend"),
        )
        .join(participation, ["run_id", "wallet"])
        .withColumn("is_repeated", F.col("qualifying_markets") >= rules.repeated_markets)
        .orderBy("run_id", F.desc("qualifying_markets"), F.desc("qualifying_spend"), "wallet")
    )
    return ranking, fills


def crowd_calibration(trades, markets, prices=None, *, rules=DEFAULT_RULES, run_id=None):
    """Use prepare_trades' clean fills and prepare_markets' dimension, or raw scoped history.

    An explicit run_id also emits five bins and a zero-coverage summary for an empty snapshot.
    """
    spark = markets.sparkSession
    if run_id is None:
        runs = markets.select("run_id").distinct()
    else:
        markets = markets.filter(F.col("run_id") == run_id)
        runs = spark.range(1).select(F.lit(run_id).alias("run_id"))
    if prices is None:
        candidates = trades.withColumnRenamed("trade_utc", "observation_utc").withColumn(
            "price_source", F.lit("trade")
        )
    else:
        candidates, _, _ = prepare_prices(prices, markets)

    latest = Window.partitionBy("run_id", "condition_id").orderBy(F.desc("observation_utc"), "record_id")
    quotes = (
        candidates.filter(
            (F.col("token_id") == F.col("yes_token_id"))
            & (F.col("observation_utc") >= F.col("cutoff_utc") - F.lit(timedelta(hours=rules.freshness_hours)))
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
            F.when(F.col("yes_price") != 0.5, (F.col("yes_price") > 0.5) == F.col("actual_yes")),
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
    observed_bins = observations.groupBy("run_id", "price_bin").agg(
        F.count("*").alias("market_count"),
        F.avg("yes_price").alias("mean_yes_price"),
        F.avg(F.col("actual_yes").cast("double")).alias("actual_yes_rate"),
    )
    bin_numbers = spark.range(5).select(F.col("id").cast("int").alias("price_bin"))
    bins = (
        runs.crossJoin(bin_numbers).join(observed_bins, ["run_id", "price_bin"], "left")
        .fillna(0, subset=["market_count"])
        .withColumn("bin_lower", F.col("price_bin") / 5)
        .withColumn("bin_upper", (F.col("price_bin") + 1) / 5)
        .orderBy("run_id", "price_bin")
    )
    summary = runs.join(coverage, "run_id", "left").groupBy("run_id").agg(
        F.count("condition_id").alias("eligible_markets"),
        F.count("yes_price").alias("observed_markets"),
        (F.count("condition_id") - F.count("yes_price")).alias("missing_or_stale_markets"),
        F.count(F.when(F.col("yes_price") == 0.5, 1)).alias("majority_ties"),
        F.count("majority_correct").alias("majority_predictions"),
        F.count(F.when(F.col("majority_correct"), 1)).alias("majority_correct_markets"),
        F.avg(F.col("majority_correct").cast("double")).alias("majority_accuracy"),
    )
    return observations, bins, summary
