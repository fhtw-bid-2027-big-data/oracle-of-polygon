# Fatih | Polygon enrichment, storage and results

Read [the data exchange schedule](../IMPLEMENTATION.md) and [shared agent instructions](../AGENTS.md). Own the Polygon adapter, MongoDB lookup cache, ClickHouse schema, Grafana provisioning and the results/demo notebook. Send proposed shared Compose and dependency changes to Orlando.

## To do

- [x] **ClickHouse.** Six `ReplacingMergeTree` tables use per-run keys and fixed-point spend. Event timestamps retain Spark's microsecond precision, and elapsed seconds accept Spark doubles. The demo loader creates missing tables and applies the precision migration for an earlier schema. [DDL](../clickhouse/init/001_fatih_results.sql) · [Migration](../clickhouse/migrations/001_enrichment_precision.sql) · [Example rows and keys](../datasets/fixtures/spark-output-examples.json)
- [x] **Trade activity.** Peyman's examples use one-hour UTC windows with key `(run_id, window_start_utc)`. Confirmed the interval and key in the shared Spark implementation and provisioned the panel. The five fixture windows total 7 fills and 22.97 in traded value. The window starting 22 November at 10:00 UTC has 2 fills worth 4.00. [Activity rows](../datasets/fixtures/spark-output-examples.json) · [Spark implementation](../spark/analytics.py)
- [x] **First real lookup.** Read `ETHERSCAN_API_KEY` from the environment, get a few observed wallets from Orlando and verify the Etherscan V2 lookup on Polygon mainnet. Wallet `0x70889280ab106f3e298cb0f6cff634a95dad0086` returned `ok` with earliest USDC.e inbound at `2025-11-08T18:48:53Z` and block/transaction evidence. Status values and UTC JSON are implemented. [Adapter](../polygon/etherscan.py) · [Demo enrichment](../datasets/demo/demo-2026-12-03-soccer/wallet_enrichment.jsonl)
- [x] **MongoDB.** An enrichment document survived container recreation with MongoDB 8.0.38, `pymongo==4.15.5` and the named volume at `/data/db`. Keep connection settings in `MONGODB_URI` and `MONGODB_DATABASE`. [Adapter](../polygon/cache.py) · [Compose](../docker-compose.yml) · [Dependencies](../polygon/requirements-fatih.txt)
- [x] **Shortlist handoff.** All 50 shortlisted wallets returned `ok`. The earliest observed transfer used pUSD for 32, USDC.e for 16 and USDC for 2. The tracked file also includes the separately verified FC Augsburg wallet for fill `:538`. The exported 51 rows allow offline replay. Live requests use the pUSD-aware cache definition, reuse verified transfers and retry previous empty or unsuccessful lookups. A mocked HTTP 429 exercised the CLI and verified that MongoDB and JSONL receive only a fixed error code. [Enrichment and source metadata](../datasets/demo/demo-2026-12-03-soccer/manifest.json) · [pUSD contract](https://docs.polymarket.com/resources/contracts)
- [x] **Grafana.** The four panels open `demo-2026-12-03-soccer` over 21 November 15:00 UTC to 30 November 21:00 UTC at `/d/oracle-polygon/oracle-of-polygon`. The range includes the one-fill opening bucket. Grafana 11.2.0 queried the soccer results twice with overridden ClickHouse credentials. Root Compose now supplies those settings. [Provisioning](../grafana/provisioning) · [Compose](../docker-compose.yml)
- [x] **Integrated serving.** Fresh and repeated startup on Orlando's demo laptop matched all six ClickHouse result digests and all four Grafana panel responses. The precision migration also passed in the automatic startup path. [Rehearsal record](orlando.md#integrated-rehearsal)
- [ ] **Results notebook and walkthrough.** Show majority accuracy with the number of predictions, ties and markets missing a timely price. Connect the five Vs and four layers to measured results and limitations. Rehearse the crowd-first walkthrough with this run's zero repeated wallets.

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

The loader uses the tracked soccer snapshot and Polygon lookups, replays the trades through Kafka and Spark, and loads all six ClickHouse tables before Grafana starts. Compose passes the same `CH_USER` and `CH_PASSWORD` to ClickHouse, the loader and Grafana. Open the dashboard and inspect the startup record with `docker compose logs demo-load`. [Dashboard](http://localhost:3000/d/oracle-polygon/oracle-of-polygon) · [Setup](../README.md) · [Loader](../ingest/start_demo.py)

### Manual recovery and diagnostics

For a standalone manual import into a volume with the original ClickHouse schema, apply the migration before importing. Replay the original Spark outputs to restore microseconds that earlier imports truncated.

```bash
docker compose exec -T clickhouse sh -c \
  'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery' \
  < clickhouse/migrations/001_enrichment_precision.sql
```

Export the six frames from Peyman's soccer notebook or the equivalent checkpointed Spark run. Use UTC with six fractional digits, and let Spark serialize elapsed seconds as a JSON number. Write the exports to ignored `data/` storage. [Soccer notebook](../spark/peyman-soccer.ipynb) · [Kafka replay setup](../README.md#replay-and-compare-both-analyses)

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

## Prompts to paste into your agent in order

**1. Prototype the enrichment and serving tables in parallel**

> Read AGENTS.md, IMPLEMENTATION.md and docs/fatih.md. Implement my Polygon adapter using Etherscan V2 on chain 137 and the team's historically appropriate collateral selection. Validate one real sample if a key and wallet list are available. Cache in MongoDB and distinguish a verified transfer, an exhausted search, an incomplete search and an API error. Use environment-based credentials. Implement ClickHouse DDL against Peyman's fixture rows and give Orlando the required Compose and dependency changes. State what was tested with real data.

**2. Shortlist and dashboard handoff**

> Consume Peyman's supplied wallet shortlist for a specified run. Export the enrichment evidence and one normalized row per wallet under the tracked demo snapshot. Verify coverage, repeated lookup behavior and no secret leakage. Provision the Grafana panels for wallet ranking, trade evidence/volume and crowd calibration against ClickHouse. Coordinate the sink with Peyman. Return the file paths, counts, field examples and SQL checks for each handoff.

**3. Prepare the Friday demonstration**

> Use the final frozen data on Orlando's laptop. Compare dashboard totals and bins with Peyman's notebook, set the correct historical time range and confirm a replay preserves logical counts. Write my executable results notebook and concise runbook with actual versions, source coverage, the five Vs and four layers. Produce a short demo sequence for both an interesting wallet example and a crowd-led presentation. Mark any unverified dependency or missing evidence.

**Message to relay:** “Peyman, here is [run ID, commit/path]. Of [N] requested wallets, [A] matched, [B] had no qualifying transfer and [C] were incomplete or failed. Please confirm the left join preserves [wallet count]. Orlando, the dashboard and notebook should show [result counts] for the same snapshot.”
