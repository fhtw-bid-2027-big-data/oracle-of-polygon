# Fatih | Polygon enrichment, storage and results

Read [the data exchange schedule](../IMPLEMENTATION.md) and [shared agent instructions](../AGENTS.md). Own the Polygon adapter, MongoDB lookup cache, ClickHouse schema, Grafana provisioning and the results/demo notebook. Send proposed shared Compose and dependency changes to Orlando.

## To do

- [ ] **Start now.** Ask Orlando for a few real wallets and Peyman for typed example result rows. Create ClickHouse tables and historical Grafana panels for ranking, crowd calibration and trade activity using clearly labeled fixture inputs while real outputs are pending. Pair with Peyman on sink keys and how retries behave.
- [ ] Verify a local Etherscan V2 API key with a Polygon mainnet request. Fetch the earliest observed positive incoming ERC-20 collateral transfer for each requested address. Validate the destination and historical token contract. Page oldest first until a qualifying event is found or results are exhausted. Distinguish no qualifying record, incomplete queries and API errors. Keep timestamps in UTC. If access fails, tell Orlando promptly and continue the independent storage/dashboard tasks.
- [ ] Persist lookup evidence and status in MongoDB. Use a unique key covering chain, wallet and lookup definition, cache successful lookups, and support retrying failed or stale entries. Show one MongoDB aggregation counting coverage. Keep the local key outside exported files.
- [ ] **Exchange Wednesday and Thursday.** Request Peyman's real shortlist each time the selected snapshot changes. Produce one enrichment row per wallet and return the tracked file, counts and statuses. Capture the source snapshot needed to replay the enrichment evidence. Make the frozen demo runnable without live Etherscan access.
- [ ] Configure ClickHouse and provision the Grafana datasource and dashboards. Ask Peyman for expected values and compare SQL results for the same run. Drill from one ranked wallet to the underlying purchases. For calibration show the mean Yes price, actual Yes rate and market count per bucket. Set the time range to the recorded historical data.
- [ ] **Thursday afternoon.** Validate two replays with Orlando and Peyman. Write the results notebook and a short runbook. Connect the five Vs and four layers to actual measurements, sources, service choices and limitations. Put the sample sizes next to the findings. Rehearse the crowd-first walkthrough for an empty or weak wallet result.

## Prompts to paste into your agent in order

**1. Prototype the enrichment and serving tables in parallel**

> Read AGENTS.md, IMPLEMENTATION.md and docs/fatih.md. Implement my Polygon adapter using Etherscan V2 on chain 137 and the team's historically appropriate collateral selection. Validate one real sample if a key and wallet list are available. Cache in MongoDB and return distinct statuses for success, empty and error. Use environment-based credentials. Also implement ClickHouse DDL against Peyman's agreed sample rows and provide Orlando with the required Compose/dependency changes. State exactly what was tested with real data.

**2. Shortlist and dashboard handoff**

> Consume Peyman's supplied wallet shortlist for a specified run. Export the enrichment evidence and one normalized row per wallet under the tracked demo snapshot. Verify coverage, repeated lookup behavior and no secret leakage. Provision the Grafana panels for wallet ranking, trade evidence/volume and crowd calibration against ClickHouse. Coordinate the sink with Peyman. Return the file paths, counts, field examples and SQL checks for each handoff.

**3. Prepare the Friday demonstration**

> Use the final frozen data on Orlando's laptop. Compare dashboard totals and bins with Peyman's notebook, set the correct historical time range and confirm a replay preserves logical counts. Write my executable results notebook and concise runbook with actual versions, source coverage, the five Vs and four layers. Produce a short demo sequence for both an interesting wallet example and a crowd-led presentation. Mark any unverified dependency or missing evidence.

**Message to relay:** “Peyman, here is [run ID, commit/path]. Of [N] requested wallets, [A] matched, [B] had no qualifying transfer and [C] were incomplete or failed. Please confirm the left join preserves [wallet count]. Orlando, the dashboard and notebook should show [result counts] for the same snapshot.”
