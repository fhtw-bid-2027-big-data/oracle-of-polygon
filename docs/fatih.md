# Fatih | Polygon enrichment, storage and results

Read [the data exchange schedule](../IMPLEMENTATION.md) and [shared agent instructions](../AGENTS.md). Own the Polygon adapter, MongoDB lookup cache, ClickHouse schema, Grafana provisioning and the results/demo notebook. Send proposed shared Compose and dependency changes to Orlando.

## To do

- [ ] **ClickHouse.** Create six result tables using the notebook's types and published per-run keys. Use `Decimal(38,25)` for spend and traded value and preserve nullable fields. Use Peyman's verified fixture expectations below. With Peyman, load the same completed `spark-fixture-v2` run twice through the sink and confirm that the served keys, counts and totals agree after both writes. Give Orlando the DDL for Compose. [Example rows and keys](../datasets/fixtures/spark-output-examples.json) · [Types](../spark/peyman.ipynb)
- [ ] **Trade activity.** Peyman's examples use one-hour UTC windows with key `(run_id, window_start_utc)`. Confirm the interval and key before provisioning the count and traded-value panel. The five fixture windows total 7 fills and 22.97 in traded value. The window starting 22 November at 10:00 UTC has 2 fills worth 4.00. [Activity rows](../datasets/fixtures/spark-output-examples.json)
- [ ] **First real lookup.** Read `ETHERSCAN_API_KEY` from the environment, get a few observed wallets from Orlando and verify the Etherscan V2 lookup on Polygon mainnet. Find the earliest positive incoming ERC-20 collateral transfer, checking the destination and historical token contract. Page oldest first until a match or exhaustion. Keep UTC timestamps. Confirm Spark's expected status values with Peyman. `ok` means a verified match, `empty` an exhausted search, `incomplete` a partial search, and `error` a failed lookup. Report access failures to Orlando. [Environment template](../.env.example)
- [ ] **MongoDB.** Give Orlando the service settings, the adapter's connection and database variable names, and the tested `pymongo` version for the shared requirements. Persist lookup evidence and status, keyed by chain, wallet and lookup definition. Cache successful lookups, allow retries for failed or stale entries, and aggregate coverage by status. Keep the local key outside exported files.
- [ ] **Exchange Wednesday and Thursday.** Request Peyman's real shortlist each time the selected snapshot changes. Produce one enrichment row per wallet and return the tracked file, counts and statuses. Peyman's fixture reports 2 requested, 1 matched and 1 missing. The missing wallet still appears in the ranking with null enrichment. Capture the source snapshot needed to replay the evidence. Make the frozen demo runnable without live Etherscan access.
- [ ] **Grafana.** Provision the ClickHouse datasource and historical panels. Filter by one `run_id`, order wallets by `qualifying_markets DESC, qualifying_spend DESC, wallet ASC`, and drill into qualifying fills. Show all five calibration bins, including count 0 and gaps for null rates. On the fixture the 60–80% bin must show 2 markets, mean Yes price 0.70 and actual Yes rate 0.50. Repeat the comparison against Peyman's real outputs and set the time range to that run.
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
