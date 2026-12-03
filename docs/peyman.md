# Peyman | Spark analytics

Read [the rules and schedule](../IMPLEMENTATION.md) and [shared agent instructions](../AGENTS.md). Own `spark/` and the executable analytics notebook. Coordinate the ClickHouse writer with Fatih and runtime/package versions with Orlando.

## To do

- [x] Verify wallet ranking, crowd calibration, majority accuracy and enrichment joins on local Spark 3.5.1. The main fixture gives 2 qualifying markets from 3 fills. The 60–80% bin has 2 markets, a mean Yes price of 0.70 and an actual Yes rate of 0.50. The edge fixture also passed. [Executed notebook](../spark/peyman.ipynb)
- [x] Save example rows and keys for Fatih. The notebook checks every field, including nullable enrichment and the four empty bins. [Output examples](../datasets/fixtures/spark-output-examples.json)
- [x] Document the producer contract and spot-check its field mapping on one real market. Spark read two normalized taker fills and one price-history row. [Producer handoff](orlando-producer.md)
- [x] Generate `wallet_shortlist.csv` from clean fills and check the fixture ordering. Join prepared enrichment lookups to the two requested wallets and verify one match and one missing lookup. [Notebook](../spark/peyman.ipynb)
- [x] Read snapshot inputs from the manifest and verify the fixture split into two gzip parts. Use the manifest's `analysis_rules` and `crowd_price_source`. [Snapshot loader](../spark/snapshot.py)
- [x] Compute trade activity for a configurable fixed UTC window. The fixture's five hourly windows total 7 fills and 22.97 in traded value. [Activity example rows](../datasets/fixtures/spark-output-examples.json)
- [x] Verify the local Kafka consumer with Spark 3.5.1 and Kafka 3.9.0. The first read and restart each retained 10 raw rows. A second publish brought the raw total to 20, with 7 clean fills and identical wallet, calibration and activity results. [Replay instructions](#read-a-kafka-replay)
- [x] Compare two local Kafka 3.9.0 topics with seven-day retention using the same 10 fixture records older than seven days. The retention check ran every second for this test. After cleanup and a broker restart, `LogAppendTime` retained all 10 and the `CreateTime` control retained zero. A fresh Spark read and a checkpoint resume both reproduced the ranking, five calibration bins, and five original UTC activity windows. [Demo broker check](orlando.md#to-do)
- [ ] **Real snapshot.** With Orlando, verify one condition/token/winner join, actual close and resolution evidence, a real shared-hash pair, duplicate and unmatched counts, and Yes-price coverage at the cutoff. Send Fatih the first real shortlist and refresh it for Thursday's snapshot. [Producer handoff](orlando-producer.md)
- [ ] **Kafka and ClickHouse.** Verify the connector and checkpointed consumer on Orlando's broker. With Fatih, agree how `foreachBatch` stages rows and how the retry-safe ClickHouse sink publishes a completed run. Retain conflicting payloads for investigation. Load the same completed run twice and compare row counts, wallet ordering, all five calibration bins including null rates, and trade-activity totals. Verify a Spark restart and second full replay on Orlando's laptop. [Demo runtime](../IMPLEMENTATION.md#demo-runtime) · [Fatih's fixture checks](fatih.md#to-do)
- [ ] **Trade activity handoff.** Confirm the window length and ClickHouse key with Fatih. Compare the trade-activity rows and totals against the real replay. [Notebook schema](../spark/peyman.ipynb)
- [ ] **Ask Fatih** to confirm the DDL and Grafana queries against the output examples. Scope to one run and order the ranking by `qualifying_markets DESC, qualifying_spend DESC, wallet ASC`. Accept all five bins and nullable rates, fixed-point spend and nullable lookup/age fields. Pair on one Kafka-to-ClickHouse count.
- [ ] **Thursday enrichment.** Apply the tested left joins to Fatih's real seven-field enrichment file. Reconcile one row per requested wallet. Report matched, empty, incomplete and failed lookups and flag any missing rows. Verify that the ranked-wallet and evidence keys survive the join. Publish elapsed seconds for verified transfers that precede the fill.
- [ ] **Final replay.** Publish both analyses and the event-time table for the frozen run. Reconcile evidence to spend, bin counts to observed markets, and both replays to the snapshot manifest. Record real results, exclusions and limitations in the notebook.

## Spark review outcomes

| Gemini finding | Verification or disposition |
| --- | --- |
| Scope, duplicate conditions and ID whitespace | Confirmed. Spark trims IDs, enforces `non_crypto`, collapses exact copies and quarantines all versions of a conflicting condition before joining. |
| Post-resolution purchases | Confirmed when resolution precedes the cutoff. Earlier purchases can qualify. Fills at or after resolution only contribute to observed participation. |
| Duplicate trade/history keys | Confirmed. Conflicts take precedence over payload validity. Rejected rows carry the reason and raw occurrence count. Valid identical copies count once, with a replay count. |
| Thresholds and spend ordering | The rules were embedded in the code and absent from the manifest. The notebook now reads them from the manifest. Decimal multiplication and summation handle equal spends across partitions. The serving query still needs the explicit ordering above. |
| Timestamp ties and input contract | Lexicographic record-ID order was already documented and deterministic. The regression checks `half:10` before `half:2` at the same instant. The function now documents its clean, market-joined trade input. |
| Bin layout and majority ties | Sparse bins were the previous interface. Peyman selected five rows per run with null rates for empty bins. Only exactly 0.50 is a majority tie. The previous tolerance also counted nearby prices as ties. |
| Missing integration outputs | The shortlist, event-time windows and enrichment coverage run from the fixture. The remaining ClickHouse and real-replay checks are listed above. |
| Notebook runtime and coverage | The previous saved output showed Spark 4.3.0 and a local Windows path. The notebook was rerun on Spark 3.5.1 with Python 3.11 and Java 17. Tests cover nonfinite values, the long token ID, bin edges, ranking ties, an empty ranking, settlement rows and the exported examples. |

## Run a snapshot

Run all cells in [the notebook](../spark/peyman.ipynb) on the agreed Spark runtime. For a real snapshot, set `POLYGON_SNAPSHOT_DIR` to `datasets/demo/<run_id>/` before starting the kernel. The shortlist is written to `data/spark/<snapshot-directory-name>/wallet_shortlist.csv`. The time window defaults to `1 hour` and can be set with `POLYGON_ACTIVITY_WINDOW`.

Coverage uses `ok` for a verified match, `empty` for a completed search with no match, and `incomplete` for a partial search. `error` and other unrecognized statuses count as failed. An absent row counts as missing. Confirm the status strings with Fatih before running his file.

## Read a Kafka replay

For the integrated soccer demo, root Compose runs the frozen Kafka replay, Spark aggregation and ClickHouse load automatically. Orlando verified 7,590 clean fills and identical serving results after the second startup. Use the commands below for a manual Spark replay or checkpoint check. [Quick start](../README.md#start-the-demo) · [Rehearsal](orlando.md#integrated-rehearsal)

Start PySpark from the repository root with the [demo Kafka connector](../IMPLEMENTATION.md#demo-runtime). Once the producer has published the snapshot, point Spark at the broker and choose a working directory for that broker, topic and run. Reuse the directory on restart. Spark reads the available offsets, writes decoded rows to checkpointed Parquet, then checks the complete batch for replay duplicates and conflicting IDs.

```python
from pathlib import Path
from spark.analytics import prepare_markets, prepare_trades
from spark.kafka_replay import materialize_kafka_trades
from spark.snapshot import load_snapshot

spark.conf.set("spark.sql.session.timeZone", "UTC")
manifest, rules, raw_markets, _, _, _ = load_snapshot(spark, Path("datasets/fixtures"))
run_id = manifest["run_id"]
markets = prepare_markets(raw_markets, run_id, rules)
raw_trades = materialize_kafka_trades(
    spark, "localhost:9094", "trades", run_id, Path("data/spark/kafka-fixture")
)
clean, rejected, replays = prepare_trades(raw_trades, markets, run_id)
print(raw_trades.count(), clean.count())
```

## Final run

> Use the agreed final snapshot and Fatih's enrichment. Verify left-join cardinality and cache coverage. Publish wallet rankings, underlying qualifying fills, crowd observations, calibration bins and volume. Reproduce the counts after replay. Write an executable analytics notebook showing an actual wallet example or an empty result, majority accuracy, calibration, sample sizes and limitations. Give me the commands and expected totals to send Fatih and Orlando.

**Message for Fatih.** “The `trade_activity` examples are in `datasets/fixtures/spark-output-examples.json`. I used one-hour UTC windows and `(run_id, window_start_utc)` as the key. Can we use those for the dashboard? For enrichment, I’m expecting `ok`, `empty`, `incomplete` or `error`.”

**When the real snapshot is ready.** “Fatih, please enrich [shortlist path, run ID, commit] and return one row per requested wallet. Orlando, [X/Y] markets have a valid price at cutoff. I need [specific missing evidence or price period].”
