"""Executable checks shared by the fixture notebook and its regression cases."""

import json
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from gzip import compress
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import functions as F

from spark.analytics import (
    AnalysisRules, ENRICHMENT_SCHEMA, MARKET_SCHEMA, PRICE_SCHEMA, TRADE_SCHEMA,
    crowd_calibration, enrich_fills, prepare_enrichment, prepare_markets, prepare_prices,
    prepare_trades, wallet_ranking,
)
from spark.snapshot import load_snapshot


def fixture_manifest(directory):
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    for name, metadata in manifest["files"].items():
        payload = (directory / name).read_bytes()
        assert sha256(payload).hexdigest() == metadata["sha256"], name
        assert len(payload.splitlines()) == metadata["rows"], name
    return manifest


def check_split_snapshot(spark, directory, raw_trades, raw_markets):
    """Check that the manifest selects the listed gzip parts and the history source."""
    manifest = fixture_manifest(directory)
    trade_lines = (directory / "trades.jsonl").read_bytes().splitlines(keepends=True)
    with TemporaryDirectory() as temporary:
        split = Path(temporary)
        del manifest["files"]["trades.jsonl"]
        for name in manifest["files"]:
            (split / name).write_bytes((directory / name).read_bytes())
        for index, lines in enumerate((trade_lines[:5], trade_lines[5:]), start=1):
            name = f"trades-{index:05d}.jsonl.gz"
            payload = compress(b"".join(lines))
            (split / name).write_bytes(payload)
            manifest["files"][name] = {"rows": len(lines), "sha256": sha256(payload).hexdigest()}
        (split / "trades.jsonl").write_bytes(b"".join(trade_lines))
        (split / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        _, rules, markets, trades, history, _ = load_snapshot(spark, split)
        assert rules == AnalysisRules(**manifest["analysis_rules"]) and history is None
        assert trades.orderBy(*trades.columns).collect() == raw_trades.orderBy(*trades.columns).collect()
        assert markets.orderBy("condition_id").collect() == raw_markets.orderBy("condition_id").collect()

        manifest["crowd_price_source"] = "prices_history"
        del manifest["files"]["wallet_enrichment.jsonl"]
        (split / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        _, _, _, _, history, lookups = load_snapshot(spark, split)
        assert history.count() == manifest["files"]["prices.jsonl"]["rows"]
        assert [row.run_id for row in history.select("run_id").distinct().collect()] == [manifest["run_id"]]
        assert lookups.schema == ENRICHMENT_SCHEMA and not lookups.take(1)


def check_output_examples(path, outputs):
    """Compare every field, including nulls, in the examples Fatih receives."""
    examples = json.loads(path.read_text(encoding="utf-8"), parse_float=Decimal)
    assert set(outputs) == set(examples)
    for name, frame in outputs.items():
        key = examples[name]["key"]
        row_json = F.to_json(F.struct(*frame.columns), {"ignoreNullFields": "false", "timeZone": "UTC"})
        actual = [json.loads(row[0], parse_float=Decimal) for row in frame.orderBy(*key).select(row_json).collect()]
        expected = sorted(examples[name]["rows"], key=lambda row: tuple(row[k] for k in key))
        assert actual == expected, name
        assert len({tuple(row[k] for k in key) for row in actual}) == len(actual), name


def _reject_counts(rejected):
    return {r.reason: r.rows for r in rejected.groupBy("reason").agg(F.sum("source_rows").alias("rows")).collect()}


def check_edge_fixture(spark, directory):
    manifest = fixture_manifest(directory)
    run_id = manifest["run_id"]
    rules = AnalysisRules(**manifest["analysis_rules"])
    expected = manifest["expected"]

    raw_markets = spark.read.json(str(directory / "markets.jsonl"), schema=MARKET_SCHEMA)
    markets, bad_markets, market_replays = prepare_markets(raw_markets, run_id, rules, with_quality=True)
    markets = markets.cache()
    assert markets.count() == expected["eligible_markets"]
    assert _reject_counts(bad_markets) == {"outside_scope": 2, "invalid_market": 1, "conflicting_condition_id": 2}
    assert [(r.condition_id, r["count"]) for r in market_replays.collect()] == [("zero", 2)]
    earlier = prepare_markets(raw_markets, run_id, replace(rules, hours_before_close=48)).first()
    assert earlier.close_utc - earlier.cutoff_utc == timedelta(hours=48)

    raw_trades = spark.read.json(str(directory / "trades.jsonl"), schema=TRADE_SCHEMA)
    clean, bad_trades, trade_replays = prepare_trades(raw_trades, markets, run_id)
    clean = clean.cache()
    assert clean.count() == 18
    assert _reject_counts(bad_trades) == {
        "invalid_trade": 8, "settlement": 1, "unmatched_market_token": 3, "conflicting_record_id": 4,
    }
    assert [(r.record_id, r["count"]) for r in trade_replays.collect()] == [("zero:1", 2)]

    ranking, fills = wallet_ranking(clean, rules)
    ranked = ranking.collect()
    assert [r.wallet for r in ranked] == expected["ranked_wallets"]
    assert [r.qualifying_markets for r in ranked] == expected["qualifying_markets"]
    assert [r.qualifying_spend for r in ranked] == list(map(Decimal, expected["qualifying_spend"]))
    assert [r.qualifying_fills for r in ranked] == [2, 1, 1, 2]
    assert [r.is_repeated for r in ranked] == [True, False, False, False]

    # A second delivery in different partitions must preserve the wallet order and totals.
    replayed, _, _ = prepare_trades(raw_trades.unionByName(raw_trades).repartition(3), markets, run_id)
    assert wallet_ranking(replayed, rules)[0].collect() == ranked
    empty_rank, empty_fills = wallet_ranking(clean, replace(rules, max_buy_price=0.05))
    assert not empty_rank.take(1) and not empty_fills.take(1)
    singles, _ = wallet_ranking(clean, replace(rules, repeated_markets=1))
    assert all(r.is_repeated for r in singles.collect())

    enrichment = spark.read.json(str(directory / "wallet_enrichment.jsonl"), schema=ENRICHMENT_SCHEMA)
    lookups, _, _ = prepare_enrichment(enrichment)
    enriched = enrich_fills(fills, lookups).collect()
    ages = {r.record_id: r.seconds_since_inbound for r in enriched}
    assert len(ages) == len(enriched) == 6
    assert ages == {"zero:1": None, "zero:2": 3600, "zero:3": 3600,
                    "zero:4": None, "twenty:1": None, "one:before": None}
    assert {r.record_id for r in enriched if r.lookup_status == "ok"} == set(ages) - {"zero:1"}

    observations, bins, majority = crowd_calibration(clean, markets, rules=rules, run_id=run_id)
    quotes = {r.condition_id: r for r in observations.collect()}
    assert (quotes["half"].record_id, quotes["half"].majority_correct) == ("half:10", None)
    assert quotes["above"].majority_correct is False and quotes["below"].majority_correct is True
    assert {name: (quotes[name].yes_price, quotes[name].price_bin) for name in
            ("zero", "twenty", "forty", "sixty", "eighty", "one")} == {
        "zero": (0.0, 0), "twenty": (0.2, 1), "forty": (0.4, 2),
        "sixty": (0.6, 3), "eighty": (0.8, 4), "one": (1.0, 4),
    }
    assert [r.market_count for r in bins.collect()] == expected["trade_bin_counts"]
    summary = majority.first()
    assert summary.majority_predictions == expected["majority_predictions"]
    assert summary.majority_correct_markets == expected["majority_correct_markets"]
    assert summary.majority_ties == expected["majority_ties"] and summary.majority_accuracy == 0.5
    _, _, at_cutoff = crowd_calibration(clean, markets, rules=replace(rules, freshness_hours=0), run_id=run_id)
    assert at_cutoff.first().observed_markets == 8

    history = spark.read.json(str(directory / "prices.jsonl"), schema=PRICE_SCHEMA).withColumn("run_id", F.lit(run_id))
    _, bad_prices, price_replays = prepare_prices(history, markets)
    assert _reject_counts(bad_prices) == {
        "conflicting_record_id": 4, "invalid_price": 1, "settlement": 1, "unmatched_yes_token": 1,
    }
    assert [(r.record_id, r["count"]) for r in price_replays.collect()] == [("p-half", 2)]
    history_obs, history_bins, _ = crowd_calibration(clean, markets, history, rules=rules, run_id=run_id)
    assert {r.record_id for r in history_obs.collect()} == {"p-zero", "p-half", "fallback", "p-one"}
    assert [r.market_count for r in history_bins.collect()] == expected["history_bin_counts"]

    _, no_bins, no_summary = crowd_calibration(clean.limit(0), markets.limit(0), run_id=run_id)
    assert [(r.price_bin, r.market_count, r.mean_yes_price, r.actual_yes_rate) for r in no_bins.collect()] == [
        (i, 0, None, None) for i in range(5)
    ]
    empty = no_summary.first()
    assert empty.eligible_markets == empty.observed_markets == empty.missing_or_stale_markets == 0
    assert empty.majority_predictions == empty.majority_ties == 0 and empty.majority_accuracy is None
    clean.unpersist()
    markets.unpersist()
