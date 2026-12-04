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
- [x] Compare two local Kafka 3.9.0 topics with seven-day retention using the same 10 fixture records older than seven days. The retention check ran every second for this test. After cleanup and a broker restart, `LogAppendTime` retained all 10 and the `CreateTime` control retained zero. A fresh Spark read and a checkpoint resume both reproduced the ranking, five calibration bins, and five original UTC activity windows. [Demo broker check](orlando.md#status)
- [x] **Real snapshot.** Verified the FC Augsburg winner, close and resolution evidence, and qualifying fill `:538`. The frozen run had 25 markets, 7,590 clean fills and zero rejected or unmatched rows. Price history covered all 25 markets. A separate diagnostic verified the shared-transaction pair. Fatih received the 50-wallet shortlist. [Soccer notebook](../notebooks/02_spark_analytics_peyman.ipynb) · [Sources and diagnostic](orlando.md#status) · [Shortlist](../datasets/demo/demo-2026-12-03-soccer/wallet_shortlist.csv)
- [x] **Kafka and ClickHouse.** The checkpointed Spark read on Orlando's demo laptop reduced 15,180 raw rows after a second publish to the same 7,590 clean fills. The loader used completed-run Spark outputs to populate ClickHouse. All six run-scoped `FINAL` results matched Spark and had identical checksums after the second load. [Loader](../ingest/start_demo.py) · [Verified rehearsal results](orlando.md#verified-results)
- [x] **Trade activity handoff.** Confirmed one-hour UTC windows with key `(run_id, window_start_utc)`. Both loads stored 111 hourly rows totaling 7,590 fills and 1,164,572.34 in observed traded value. Grafana plots those values and fills gaps between observed hours with zeros. [Panel checks](fatih.md#dashboard-panels) · [ClickHouse schema](../clickhouse/init/001_fatih_results.sql)
- [x] **Serving contract.** Confirmed the DDL and run-filtered Grafana queries. Wallet ranking sorts by `qualifying_markets DESC, qualifying_spend DESC, wallet ASC`. The fixture verified null rates in empty bins. The soccer replay verified all five bins, fixed-point spend and nullable enrichment fields. [Fatih's checks](fatih.md#spark-fixture-expectations-for-clickhouse) · [Grafana queries](../grafana/provisioning/dashboards/oracle.json)
- [x] **Final enrichment.** Matched all 50 requested wallets, with zero empty, incomplete, failed or missing lookups. The separate Augsburg sample brought the enrichment file to 51 rows. The joins preserved all 13 ranked wallets and 24 qualifying fills. Three ranked wallets have verified lookups, and five qualifying fills show elapsed time, including 33,232,784 seconds for `:538`. [Soccer notebook](../notebooks/02_spark_analytics_peyman.ipynb) · [Enrichment handoff](fatih.md#serve-the-soccer-snapshot)
- [x] **Final replay.** Both loads served 13 ranked wallets, 24 qualifying fills, 25 crowd observations, 5 bins, 1 summary and 111 activity windows. Evidence spend matched the ranking, and bin counts summed to 25 observed markets. The crowd had 17 correct predictions out of 24, with one tie. Zero wallets qualified in multiple markets. [Soccer findings](../notebooks/02_spark_analytics_peyman.ipynb) · [Verified rehearsal results](orlando.md#verified-results)

Fatih's results notebook and the five panels in the rehearsed revision passed on Orlando's demo laptop against a clean Compose replay. The current dashboard also charts crowd outcomes by bin. [Cross-run record](orlando.md#final-dashboard-and-notebook-cross-run) · [Current panel checks](fatih.md#dashboard-panels)

## Spark review outcomes

| Gemini finding | Verification or disposition |
| --- | --- |
| Scope, duplicate conditions and ID whitespace | Confirmed. Spark trims IDs, enforces `non_crypto`, collapses exact copies and quarantines all versions of a conflicting condition before joining. |
| Post-resolution purchases | Confirmed when resolution precedes the cutoff. Earlier purchases can qualify. Fills at or after resolution only contribute to observed participation. |
| Duplicate trade/history keys | Confirmed. Conflicts take precedence over payload validity. Rejected rows carry the reason and raw occurrence count. Valid identical copies count once, with a replay count. |
| Thresholds and spend ordering | The rules were embedded in the code and absent from the manifest. The notebook now reads them from the manifest. Decimal multiplication and summation handle equal spends across partitions. Grafana applies the same explicit ranking order. |
| Timestamp ties and input contract | Lexicographic record-ID order was already documented and deterministic. The regression checks `half:10` before `half:2` at the same instant. The function now documents its clean, market-joined trade input. |
| Bin layout and majority ties | Sparse bins were the previous interface. Peyman selected five rows per run with null rates for empty bins. Only exactly 0.50 is a majority tie. The previous tolerance also counted nearby prices as ties. |
| Missing integration outputs | The shortlist, event-time windows and enrichment coverage were verified from the fixture through the real soccer run and ClickHouse replay. |
| Notebook runtime and coverage | The previous saved output showed Spark 4.3.0 and a local Windows path. The notebook was rerun on Spark 3.5.1 with Python 3.11 and Java 17. Tests cover nonfinite values, the long token ID, bin edges, ranking ties, an empty ranking, settlement rows and the exported examples. |

## Run a snapshot

Run all cells in [the general notebook](../spark/peyman.ipynb) on the agreed Spark runtime. For a real snapshot, set `POLYGON_SNAPSHOT_DIR` to `datasets/demo/<run_id>/` before starting the kernel. The shortlist is written to `data/spark/<snapshot-directory-name>/wallet_shortlist.csv`. The time window defaults to `1 hour` and can be set with `POLYGON_ACTIVITY_WINDOW`. For the frozen soccer run, open the [soccer notebook](../notebooks/02_spark_analytics_peyman.ipynb).

Coverage uses `ok` for a verified match, `empty` for a completed search with no match, and `incomplete` for a partial search. `error` and other unrecognized statuses count as failed. An absent row counts as missing.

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

The demo uses `demo-2026-12-03-soccer` and its tracked enrichment. Use the README to reproduce the integrated replay, and Orlando's rehearsal record to compare the ClickHouse totals after startup. [Demo startup](../README.md#start-the-demo) · [Expected serving results](orlando.md#verified-results)
