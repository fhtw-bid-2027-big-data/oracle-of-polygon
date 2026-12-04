# Fatih | Polygon enrichment, storage and results

Read [the data exchange schedule](../IMPLEMENTATION.md) and [shared agent instructions](../AGENTS.md). Own the Polygon adapter, MongoDB lookup cache, ClickHouse schema, Grafana provisioning and the results/demo notebook. Send proposed shared Compose and dependency changes to Orlando.

## To do

- [x] **ClickHouse.** Six `ReplacingMergeTree` tables use per-run keys and fixed-point spend. Event timestamps retain Spark's microsecond precision, and elapsed seconds accept Spark doubles. The demo loader creates missing tables and applies the precision migration for an earlier schema. [DDL](../clickhouse/init/001_fatih_results.sql) · [Migration](../clickhouse/migrations/001_enrichment_precision.sql) · [Example rows and keys](../datasets/fixtures/spark-output-examples.json)
- [x] **Trade activity.** Spark uses one-hour UTC windows with key `(run_id, window_start_utc)`. The five fixture windows total 7 fills and 22.97 in traded value. The dashboard plots fills as bars and traded value as a line. [Panel checks](#dashboard-panels) · [Spark implementation](../spark/analytics.py)
- [x] **First real lookup.** Read `ETHERSCAN_API_KEY` from the environment, get a few observed wallets from Orlando and verify the Etherscan V2 lookup on Polygon mainnet. Wallet `0x70889280ab106f3e298cb0f6cff634a95dad0086` returned `ok` with earliest USDC.e inbound at `2025-11-08T18:48:53Z` and block/transaction evidence. Status values and UTC JSON are implemented. [Adapter](../polygon/etherscan.py) · [Demo enrichment](../datasets/demo/demo-2026-12-03-soccer/wallet_enrichment.jsonl)
- [x] **MongoDB.** An enrichment document survived container recreation with MongoDB 8.0.38, `pymongo==4.15.5` and the named volume at `/data/db`. Keep connection settings in `MONGODB_URI` and `MONGODB_DATABASE`. [Adapter](../polygon/cache.py) · [Compose](../docker-compose.yml) · [Dependencies](../polygon/requirements-fatih.txt)
- [x] **Shortlist handoff.** All 50 shortlisted wallets returned `ok`. The earliest observed transfer used pUSD for 32, USDC.e for 16 and USDC for 2. The tracked file also includes the separately verified FC Augsburg wallet for fill `:538`. The exported 51 rows allow offline replay. Live requests use the pUSD-aware cache definition, reuse verified transfers and retry previous empty or unsuccessful lookups. A mocked HTTP 429 exercised the CLI and verified that MongoDB and JSONL receive only a fixed error code. [Enrichment and source metadata](../datasets/demo/demo-2026-12-03-soccer/manifest.json) · [pUSD contract](https://docs.polymarket.com/resources/contracts)
- [x] **Grafana.** Six panels show the soccer results, starting with the crowd summary, calibration and outcome counts. The historical UTC range includes the one-fill opening bucket. The serving rehearsal verified overridden ClickHouse credentials on Grafana 11.2.0, with settings supplied by Compose. [Panel checks](#dashboard-panels) · [Provisioning](../grafana/provisioning)
- [x] **Integrated serving.** Fresh and repeated startup on Orlando's demo laptop matched all six ClickHouse result digests and all four Grafana panel responses. The precision migration also passed in the automatic startup path. [Rehearsal record](orlando.md#integrated-rehearsal)
- [x] **Results notebook and walkthrough.** The executed notebook seeds and aggregates all 51 frozen lookups in MongoDB, reconciles the six ClickHouse result sets and saves the crowd calibration plot. It connects the four layers and five Vs to the run. The timed walkthrough starts with crowd calibration because this run has zero repeated wallets. [Results notebook](../notebooks/03_results_serving_fatih.ipynb) · [Walkthrough](#10-minute-crowd-first-walkthrough)

### Spark fixture expectations for ClickHouse

Peyman's local ClickHouse 24.8.14.39 smoke test imported all six samples twice as `JSONEachRow` into scratch `ReplacingMergeTree` tables. A `FINAL` query matched every sample row after both imports. Repeat these checks through the demo sink and Grafana queries, filtering each table to `run_id = 'spark-fixture-v2'`.

| Table | Rows | Expected values |
|---|---:|---|
| `wallet_ranking` | 1 | The wallet traded 3 markets, with 2 qualifying markets, 3 qualifying fills and 10.00 spend. Its enrichment fields are null. |
| `qualifying_fills` | 3 | Evidence spend sums to 10.00. `park:1` and `park:2` share a transaction hash and have distinct record IDs. |
| `crowd_observations` | 2 | Library at 0.78 with outcome No, and park at 0.62 with outcome Yes. |
| `calibration_bins` | 5 | The 60–80% bin has 2 markets, mean Yes price 0.70 and actual Yes rate 0.50. The four empty bins have count 0 and two null rates. |
| `crowd_summary` | 1 | 3 eligible markets, 2 observed, 1 missing or stale, 0 ties and 1 correct majority prediction out of 2. |
| `trade_activity` | 5 | 7 fills worth 22.97 across the one-hour UTC windows. |

Use the [edge fixture's four-wallet ranking](../datasets/fixtures/edges/manifest.json) to check the Grafana sort. Among the wallets with one qualifying market, `0xdddd…` at 0.40 sorts ahead of `0xaaaa…` and `0xbbbb…` at 0.30. The equal-spend wallets sort by address.

## Serve the soccer snapshot

Start the demo from the repository root.

```bash
docker compose up -d --build --wait
```

The loader seeds MongoDB with the 51 tracked Polygon lookups, replays the soccer trades through Kafka and Spark, and loads all six ClickHouse tables before Grafana starts. Compose passes the same `CH_USER` and `CH_PASSWORD` to ClickHouse, the loader and Grafana. Open the dashboard and inspect the lookup status counts and replay record with `docker compose logs demo-load`. [Dashboard](http://localhost:3000/d/oracle-polygon/oracle-of-polygon) · [Setup](../README.md) · [Loader](../ingest/start_demo.py)

### Dashboard panels

The dashboard defaults to `demo-2026-12-03-soccer` and **21 November 2026 15:00 UTC to 30 November 2026 21:00 UTC**. Each panel queries one of the six ClickHouse result tables with `FINAL` and filters to the selected run.

| Panel | ClickHouse table | Soccer check |
|---|---|---|
| Crowd summary | `crowd_summary` | 17/24 correct (70.8%), one tie, 25/25 markets observed, zero missing or stale |
| Crowd calibration | `calibration_bins` | Mean Yes price and actual Yes rate side by side. Bin sizes are 3, 13, 6, 2 and 1. |
| Crowd outcomes by price bin | `crowd_observations` | Stacked counts of 17 correct, 7 incorrect and 1 tie. The tie falls in the 40–<60% bin. |
| Trade activity | `trade_activity` | Fills are bars on the left axis. Traded value is a line on the right. The peak is 1,659 fills and 311,011.26 in traded value at 15:00 UTC on 29 November. |
| Repeated winner purchases | `wallet_ranking` | 13 ranked wallets, zero repeated qualifiers |
| Qualifying fill drill-down | `qualifying_fills` | 24 fills. Augsburg `:538` shows 33,232,784 seconds since its observed inbound transfer. |

For the default range, the activity chart adds zero-valued hours between observed buckets for 222 plotted hours. The 111 stored hours still sum to 7,590 fills, including one in the first bucket. [Dashboard configuration](../grafana/provisioning/dashboards/oracle.json)

### Manual recovery and diagnostics

For a standalone manual import into a volume with the original ClickHouse schema, apply the migration before importing. Replay the original Spark outputs to restore microseconds that earlier imports truncated.

```bash
docker compose exec -T clickhouse sh -c \
  'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery' \
  < clickhouse/migrations/001_enrichment_precision.sql
```

Export the six frames from Peyman's soccer notebook or the equivalent checkpointed Spark run. Use UTC with six fractional digits, and let Spark serialize elapsed seconds as a JSON number. Write the exports to ignored `data/` storage. [Soccer notebook](../notebooks/02_spark_analytics_peyman.ipynb) · [Kafka replay setup](../README.md#replay-and-compare-both-analyses)

```python
frames = {
    "wallet_ranking": ranked_wallets,
    "qualifying_fills": qualifying_fills,
    "crowd_observations": observations,
    "calibration_bins": bins,
    "crowd_summary": majority,
    "trade_activity": activity,
}
spark.conf.set("spark.sql.session.timeZone", "UTC")
for table, frame in frames.items():
    (frame.write.mode("overwrite")
        .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX")
        .option("ignoreNullFields", "false")
        .json(f"data/soccer-results/{table}"))
```

Load the completed output directories. For the retry check, rerun the insert and compare the rows using `FINAL` with `run_id = 'demo-2026-12-03-soccer'`.

```bash
for table in wallet_ranking qualifying_fills crowd_observations calibration_bins crowd_summary trade_activity; do
  cat data/soccer-results/"$table"/part-*.json | docker compose exec -T clickhouse sh -c \
    'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" \
     --date_time_input_format best_effort --query "INSERT INTO oracle.$1 FORMAT JSONEachRow"' sh "$table"
done
```

The local check used Spark 3.5.1, Kafka 3.9.0 and ClickHouse 24.8.14.39. The frozen files produced 7,590 clean fills. A restarted Spark read of two Kafka publishes produced 15,180 raw rows and the same 7,590 clean fills. After a repeat insert and the Kafka result insert, all six `FINAL` result sets matched the initial load. They contained 13 ranked wallets, 24 qualifying fills, 25 crowd observations, 5 bins, 1 summary and 111 activity windows. ClickHouse retained the `:538` elapsed value of 33,232,784 seconds and the source close times down to the microsecond. The migration preserved the existing fixture rows in all six tables.

All 13 qualifying wallets survived the enrichment join. Three have a verified lookup, including the separate Augsburg sample, and five qualifying fills have elapsed time from a prior observed transfer. The crowd had 17 correct predictions out of 24 and one tie. Orlando confirmed these logical results in the automated serving rehearsal. [Rehearsal results](orlando.md#verified-results)

**Handoff for Peyman.** The seven-field enrichment schema is unchanged. `wallet_enrichment.jsonl` has 50 successful shortlist lookups and one additional Augsburg lookup. Use the existing run-scoped left joins. The qualifying drill-down for `:538` still has `seconds_since_inbound = 33232784`.

## 10-minute crowd-first walkthrough

Before the clock starts, run the following from the repository root. Check that `demo-load` exited with code 0 and its log reports 7,590 clean fills and six result tables. Open the dashboard, the sources and Spark notebooks, and Fatih's results notebook. Set the dashboard to `demo-2026-12-03-soccer` and **21 November 2026 15:00 UTC to 30 November 2026 21:00 UTC** so the first activity bucket stays visible. Use `GF_USER` and `GF_PASSWORD` from the local environment to sign in. [Dashboard](http://localhost:3000/d/oracle-polygon/oracle-of-polygon) · [Kafka UI](http://localhost:8080/) · [Sources notebook](../notebooks/01_sources_orlando.ipynb) · [Spark notebook](../notebooks/02_spark_analytics_peyman.ipynb) · [Results notebook](../notebooks/03_results_serving_fatih.ipynb)

```sh
docker compose up -d --build --wait
docker compose ps -a
docker compose logs --tail 20 demo-load
```

For notebook execution, activate the project Python environment and run the commands below. The notebook reads ClickHouse through the local Compose credentials, uses the frozen Polygon evidence for the MongoDB round-trip and makes no live source requests. [Python setup](../README.md#set-up-a-local-development-runtime)

```sh
python -m pip install -r polygon/requirements-fatih.txt clickhouse-connect pandas matplotlib notebook
python -m notebook notebooks/03_results_serving_fatih.ipynb
```

| Time | Speaker and screen | What to show |
|---|---|---|
| 0:00–2:00 | Orlando · dashboard, source manifest and Kafka UI | Open with 17 correct of 24 majority predictions (70.8%). Show the **Data Source** layer and the frozen input from Polymarket and Polygon via Etherscan. Point to the manifest's 25 soccer markets, 7,590 taker fills and 7,224 Yes-price observations. Open Kafka topic `trades-demo-2026-12-03-soccer` and hand off to Peyman with the run ID and replay count. |
| 2:00–5:00 | Peyman · Spark notebook | Show the **Data Analysis** layer. Spark joins fills to the winning token, keeps historical UTC times and deduplicates replayed IDs. The second rehearsal publish gave 15,180 raw rows and the same 7,590 clean fills. For calibration, pick the last eligible Yes price 48–24 hours before close. For wallets, show the winning BUY rule of price at most 0.30 and at least 24 hours before close. Hand off 25 timely prices, 24 qualifying fills, 13 qualifying wallets and zero repeated wallets to Fatih. |
| 5:00–7:00 | Fatih · Crowd summary, calibration and outcomes | Show the **Data Output** layer. Explain the one exact 0.50 tie and zero missing or stale prices across 25 markets. In the 20–40% bin, the mean Yes price was 26.0% and the actual Yes rate 30.8%. The outcomes chart shows 9 correct and 4 incorrect predictions in that bin, and the single tie in the 40–60% bin. Bin sizes range from 1 to 13 markets. |
| 7:00–9:00 | Fatih · ranking, fill drill-down and results notebook | Show the **Data Storage** layer. ClickHouse serves six run-scoped tables and MongoDB stores observed transfer evidence. Point to the 50 successful shortlist lookups plus the Augsburg sample and the 3 of 13 ranked wallets with verified lookups. Find Augsburg fill `:538`, a purchase of 100 shares at 0.23. Its earliest observed qualifying inbound transfer occurred 33,232,784 seconds earlier. The evidence describes one wallet's activity, with no established owner identity or motive. |
| 9:00–10:00 | Fatih · Trade activity and notebook conclusion | Point to the 29 November 15:00 UTC peak of 1,659 fills and 311,011.26 in traded value. Use 14,890 input rows in 3,620,226 bytes for volume, 2,429–2,556 acknowledged fills/s for replay velocity, distinct fill, price and transfer records for variety, and deduplication and price coverage for veracity. Close with 70.8% majority accuracy and zero repeated qualifiers. |

If Grafana is unavailable during the talk, show the saved results notebook output for the summary, calibration and Augsburg evidence. If Kafka UI is unavailable, show the replay count in `docker compose logs --tail 20 demo-load` and the saved Spark output. Once images, the loader and the Grafana plugin are staged, use `docker compose up -d --no-build --pull never --wait` to avoid pulls during an offline rehearsal. [Manual recovery](#manual-recovery-and-diagnostics)

In the recorded cross-run on Orlando's demo laptop, the loader seeded 51 lookups on fresh volumes, all seven notebook code cells passed, and the five panels at the time matched their ClickHouse queries. The activity and outcomes charts matched the frozen run and rendered on the local Compose stack. Recheck them on the demo laptop. [Cross-run record](orlando.md#final-dashboard-and-notebook-cross-run)

## Prompts to paste into your agent in order

**1. Prototype the enrichment and serving tables in parallel**

> Read AGENTS.md, IMPLEMENTATION.md and docs/fatih.md. Implement my Polygon adapter using Etherscan V2 on chain 137 and the team's historically appropriate collateral selection. Validate one real sample if a key and wallet list are available. Cache in MongoDB and distinguish a verified transfer, an exhausted search, an incomplete search and an API error. Use environment-based credentials. Implement ClickHouse DDL against Peyman's fixture rows and give Orlando the required Compose and dependency changes. State what was tested with real data.

**2. Shortlist and dashboard handoff**

> Consume Peyman's supplied wallet shortlist for a specified run. Export the enrichment evidence and one normalized row per wallet under the tracked demo snapshot. Verify coverage, repeated lookup behavior and no secret leakage. Provision the Grafana panels for wallet ranking, trade evidence/volume and crowd calibration against ClickHouse. Coordinate the sink with Peyman. Return the file paths, counts, field examples and SQL checks for each handoff.

**3. Prepare the Friday demonstration**

> Use the final frozen data on Orlando's laptop. Compare dashboard totals and bins with Peyman's notebook, set the correct historical time range and confirm a replay preserves logical counts. Write my executable results notebook and concise runbook with actual versions, source coverage, the five Vs and four layers. Produce a short demo sequence for both an interesting wallet example and a crowd-led presentation. Mark any unverified dependency or missing evidence.

**Message to relay:** “Peyman, here is [run ID, commit/path]. Of [N] requested wallets, [A] matched, [B] had no qualifying transfer and [C] were incomplete or failed. Please confirm the left join preserves [wallet count]. Orlando, the dashboard and notebook should show [result counts] for the same snapshot.”
