# Fatih | Polygon enrichment, storage and results

Read [the data exchange schedule](../IMPLEMENTATION.md) and [shared agent instructions](../AGENTS.md). Own the Polygon adapter, MongoDB lookup cache, ClickHouse schema, Grafana provisioning and the results/demo notebook. Send proposed shared Compose and dependency changes to Orlando.

## To do

- [x] **ClickHouse.** Added six `ReplacingMergeTree` result tables with `Decimal(38,25)` and published per-run keys. Docker daemon started; `docker compose ps` confirmed the 24.8 ClickHouse container is healthy and running. Initialization created all six tables in the `oracle` database. Verified `spark-fixture-v2` twice through JSONEachRow: ranking 1, qualifying fills 3, crowd observations 2, calibration bins 5, crowd summary 1 and trade activity 5. [DDL](../clickhouse/init/001_fatih_results.sql) · [Example rows and keys](../datasets/fixtures/spark-output-examples.json)
- [x] **Trade activity.** Peyman's examples use one-hour UTC windows with key `(run_id, window_start_utc)`. Confirmed the interval and key in the shared Spark implementation and provisioned the panel. The five fixture windows total 7 fills and 22.97 in traded value. The window starting 22 November at 10:00 UTC has 2 fills worth 4.00. [Activity rows](../datasets/fixtures/spark-output-examples.json) · [Spark implementation](../spark/analytics.py)
- [x] **First real lookup.** Read `ETHERSCAN_API_KEY` from the environment, get a few observed wallets from Orlando and verify the Etherscan V2 lookup on Polygon mainnet. Wallet `0x70889280ab106f3e298cb0f6cff634a95dad0086` returned `ok` with earliest USDC.e inbound at `2025-11-08T18:48:53Z` and block/transaction evidence. Status values and UTC JSON are implemented. [Adapter](../polygon/etherscan.py) · [Demo enrichment](../datasets/demo/demo-2026-12-03-soccer/wallet_enrichment.jsonl)
- [x] **MongoDB.** Added the cache adapter and a Compose proposal with `MONGODB_URI`, `MONGODB_DATABASE`, lookup identity and retry-safe status handling. Tested `pymongo==4.15.5`; Docker/MongoDB runtime integration remains pending on Orlando's laptop. [Adapter](../polygon/cache.py) · [Compose proposal](../polygon/compose-mongo.yml) · [Dependencies](../polygon/requirements-fatih.txt)
- [ ] **Exchange Wednesday and Thursday.** Request Peyman's real shortlist each time the selected snapshot changes. Produce one enrichment row per wallet and return the tracked file, counts and statuses. Peyman's fixture reports 2 requested, 1 matched and 1 missing. The missing wallet still appears in the ranking with null enrichment. Capture the source snapshot needed to replay the evidence. Make the frozen demo runnable without live Etherscan access.
- [x] **Grafana.** Provisioned the ClickHouse datasource and four historical panels, with one-run wallet, activity, calibration and fill drill-down queries. Docker verified Grafana health and discovered the `Oracle of Polygon` dashboard at `/d/oracle-polygon/oracle-of-polygon`. The datasource now has the stable UID `clickhouse-main`. The `spark-fixture-v2` data is loaded, and the dashboard default run is set to that fixture. Real demo rows still require the Spark-to-ClickHouse sink. [Provisioning](../grafana/provisioning) · [Dashboard](../grafana/provisioning/dashboards/oracle.json)
- [ ] **Thursday afternoon.** Validate two replays with Orlando and Peyman. In the results notebook, show majority accuracy with the number of predictions, ties and markets missing a timely price. Connect the five Vs and four layers to measured results and limitations. Write the short runbook and rehearse the crowd-first walkthrough for an empty or weak wallet result.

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

## Prompts to paste into your agent in order

**1. Prototype the enrichment and serving tables in parallel**

> Read AGENTS.md, IMPLEMENTATION.md and docs/fatih.md. Implement my Polygon adapter using Etherscan V2 on chain 137 and the team's historically appropriate collateral selection. Validate one real sample if a key and wallet list are available. Cache in MongoDB and distinguish a verified transfer, an exhausted search, an incomplete search and an API error. Use environment-based credentials. Implement ClickHouse DDL against Peyman's fixture rows and give Orlando the required Compose and dependency changes. State what was tested with real data.

**2. Shortlist and dashboard handoff**

> Consume Peyman's supplied wallet shortlist for a specified run. Export the enrichment evidence and one normalized row per wallet under the tracked demo snapshot. Verify coverage, repeated lookup behavior and no secret leakage. Provision the Grafana panels for wallet ranking, trade evidence/volume and crowd calibration against ClickHouse. Coordinate the sink with Peyman. Return the file paths, counts, field examples and SQL checks for each handoff.

**3. Prepare the Friday demonstration**

> Use the final frozen data on Orlando's laptop. Compare dashboard totals and bins with Peyman's notebook, set the correct historical time range and confirm a replay preserves logical counts. Write my executable results notebook and concise runbook with actual versions, source coverage, the five Vs and four layers. Produce a short demo sequence for both an interesting wallet example and a crowd-led presentation. Mark any unverified dependency or missing evidence.

**Message to relay:** “Peyman, here is [run ID, commit/path]. Of [N] requested wallets, [A] matched, [B] had no qualifying transfer and [C] were incomplete or failed. Please confirm the left join preserves [wallet count]. Orlando, the dashboard and notebook should show [result counts] for the same snapshot.”
