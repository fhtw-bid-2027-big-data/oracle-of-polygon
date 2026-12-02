# Fatih | Polygon enrichment, storage and results

Read [the data exchange schedule](../IMPLEMENTATION.md) and [shared agent instructions](../AGENTS.md). Own the Polygon adapter, MongoDB lookup cache, ClickHouse schema, Grafana provisioning and the results/demo notebook. Send proposed shared Compose and dependency changes to Orlando.

## To do

- [ ] **ClickHouse.** Create the five result tables from Peyman's checked fixture rows and notebook schema. Use the published per-run keys, `Decimal(38,25)` for spend and nullable fields as specified. Load the fixture and compare SQL counts and values with the examples. Agree retry behavior with Peyman and give Orlando the DDL for Compose. [Example rows and keys](../datasets/fixtures/spark-output-examples.json) · [Types](../spark/peyman.ipynb)
- [ ] **Trade activity.** Agree the UTC window length and table key with Peyman. Use his forthcoming example row to add the count and traded-value table and panel. Check both totals after replay.
- [ ] **First real lookup.** Get a few observed wallets from Orlando and verify a local Etherscan V2 key on Polygon mainnet. Find the earliest positive incoming ERC-20 collateral transfer, checking the destination and historical token contract. Page oldest first until a match or exhaustion. Keep UTC timestamps. Agree the status values with Peyman, including `ok` for a verified match and distinct statuses for empty, incomplete and failed lookups. Report access failures to Orlando.
- [ ] **MongoDB.** Give Orlando the service settings and Python dependency. Persist lookup evidence and status, keyed by chain, wallet and lookup definition. Cache successful lookups, allow retries for failed or stale entries, and aggregate coverage by status. Keep the local key outside exported files.
- [ ] **Exchange Wednesday and Thursday.** Request Peyman's real shortlist each time the selected snapshot changes. Produce one enrichment row per wallet and return the tracked file, counts and statuses. Capture the source snapshot needed to replay the enrichment evidence. Make the frozen demo runnable without live Etherscan access.
- [ ] **Grafana.** Provision the ClickHouse datasource and historical panels. Filter by one `run_id`, order wallets by `qualifying_markets DESC, qualifying_spend DESC, wallet ASC`, and drill into qualifying fills. Show all five calibration bins, including count 0 and gaps for null rates. On the fixture the 60–80% bin must show 2 markets, mean Yes price 0.70 and actual Yes rate 0.50. Repeat the comparison against Peyman's real outputs and set the time range to that run.
- [ ] **Thursday afternoon.** Validate two replays with Orlando and Peyman. In the results notebook, show majority accuracy with the number of predictions, ties and markets missing a timely price. Connect the five Vs and four layers to measured results and limitations. Write the short runbook and rehearse the crowd-first walkthrough for an empty or weak wallet result.

## Prompts to paste into your agent in order

**1. Prototype the enrichment and serving tables in parallel**

> Read AGENTS.md, IMPLEMENTATION.md and docs/fatih.md. Implement my Polygon adapter using Etherscan V2 on chain 137 and the team's historically appropriate collateral selection. Validate one real sample if a key and wallet list are available. Cache in MongoDB and distinguish a verified transfer, an exhausted search, an incomplete search and an API error. Use environment-based credentials. Implement ClickHouse DDL against Peyman's fixture rows and give Orlando the required Compose and dependency changes. State what was tested with real data.

**2. Shortlist and dashboard handoff**

> Consume Peyman's supplied wallet shortlist for a specified run. Export the enrichment evidence and one normalized row per wallet under the tracked demo snapshot. Verify coverage, repeated lookup behavior and no secret leakage. Provision the Grafana panels for wallet ranking, trade evidence/volume and crowd calibration against ClickHouse. Coordinate the sink with Peyman. Return the file paths, counts, field examples and SQL checks for each handoff.

**3. Prepare the Friday demonstration**

> Use the final frozen data on Orlando's laptop. Compare dashboard totals and bins with Peyman's notebook, set the correct historical time range and confirm a replay preserves logical counts. Write my executable results notebook and concise runbook with actual versions, source coverage, the five Vs and four layers. Produce a short demo sequence for both an interesting wallet example and a crowd-led presentation. Mark any unverified dependency or missing evidence.

**Message to relay:** “Peyman, here is [run ID, commit/path]. Of [N] requested wallets, [A] matched, [B] had no qualifying transfer and [C] were incomplete or failed. Please confirm the left join preserves [wallet count]. Orlando, the dashboard and notebook should show [result counts] for the same snapshot.”
