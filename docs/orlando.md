# Orlando | Polymarket ingestion and demo laptop

Orlando owns the Polymarket adapters, tracked input snapshots, Kafka replay, shared runtime files and sources notebook. [Implementation plan](../IMPLEMENTATION.md) · [Producer contract](orlando-producer.md) · [Run instructions](../README.md) · [Sources notebook](../notebooks/01_sources_orlando.ipynb)

## Status

- [x] **Demo runtime.** The pinned Kafka 3.9.0 broker ran on the demo laptop. The Apache Spark 3.5.1 master and worker now start with explicit foreground commands. The master registered one worker with two cores and 2 GiB of RAM, and the worker ran the Spark Pi example. The local PySpark file check used Spark 3.5.1, Scala 2.12.18, Java 17.0.21.1 and Python 3.11.18. [Compose](../docker-compose.yml) · [Setup and broker addresses](../README.md)
- [x] **Markets and fills.** Collect a bounded list of reviewed soccer moneyline markets. Match Gamma and CLOB token IDs, corroborate the winner using final payouts, and compare the latest observed trade with Gamma's recorded close. Crawl the per-condition taker feed to the terminal cursor, cache successful pages, normalize fills and write stable snapshot-local IDs. [Market adapter](../ingest/gamma_producer.py) · [Fill adapter](../ingest/data_producer.py) · [Snapshot tool](../ingest/snapshot.py)
- [x] **Small snapshot.** `demo-2026-12-03-verified` contains 5 markets, 1,912 taker fills across 554 wallets and 1,445 price-history rows. History gives timely Yes prices for 5 of 5 markets. Trades alone cover 4 of 5. [Manifest](../datasets/demo/demo-2026-12-03-verified/manifest.json)
- [x] **Bounded expansion.** `demo-2026-12-03-soccer` contains 25 markets, 7,590 taker fills across 1,666 wallets and 7,224 price-history rows. History covers all 25 markets at the cutoff and trades cover 17. One candidate had a fill later than its recorded Gamma close and was excluded. The manifest includes selection, exclusions, evidence, pagination, file hashes, byte counts and versions. Demo JSONL uses LF across checkouts. [Manifest](../datasets/demo/demo-2026-12-03-soccer/manifest.json) · [Git attributes](../datasets/demo/.gitattributes)
- [x] **Spark file check.** The 25 markets and 7,590 fills passed with zero rejected market or trade rows. There were 24 qualifying fills from 13 wallets, with zero wallets qualifying across two markets. The crowd was correct for 17 of 24 majority predictions (70.8%), with one tie. [Spark verification command](../README.md)
- [x] **Kafka publish and retention.** Replay verifies manifest hashes and counts, configures `LogAppendTime`, sends the original payload, and reads back acknowledged offsets. On the demo broker, all 10 fixture records older than seven days remained readable after a retention check and broker restart. The `CreateTime` control retained zero. [Replay tool](../ingest/replay.py) · [Run instructions](../README.md)
- [x] **Shared-transaction diagnostic.** Two live reads of the feed including maker rows returned the same two maker fills for transaction `0x56c89c25715052e9b7658a8ff58c1803ad6de43d39b0aed0d5371d598f89a9ed`. Source ordinals 14 and 16 preserved distinct wallets, prices and sizes. The diagnostic topic retained both records for each of two publishes. The production taker-only cohort contained zero shared-hash pairs. [Identity contract](orlando-producer.md#2-collect-fills-and-assign-replay-ids)
- [x] **Sources notebook.** Executed the checksum, pagination, join and cutoff checks for both corrected snapshots. [Notebook](../notebooks/01_sources_orlando.ipynb)
- [x] **Real Kafka check.** The frozen file read, first Kafka read, checkpoint restart after broker recreation, and second publish produced the same ranking, evidence, calibration and activity rows. Each publish acknowledged and reread 7,590 records. The Kafka log persisted through container recreation, and the final Spark read reduced 15,180 raw rows to 7,590 clean fills. [Run instructions](../README.md)
- [x] **Peer handoff.** Peyman's soccer notebook confirms the real join and both analyses. The tracked shortlist has 50 wallets, and Fatih's enrichment covers all 50 plus the separate Augsburg sample. ClickHouse schema and Grafana provisioning are on `main`. [Soccer notebook](../notebooks/02_spark_analytics_peyman.ipynb) · [Serving setup](fatih.md#serve-the-soccer-snapshot)
- [x] **Integrated rehearsal.** Recorded the verified revision and run ID. Two Kafka-to-Spark replays and ClickHouse loads served identical results through Grafana. [Rehearsal record](#integrated-rehearsal)

The original `demo-2026-12-03` export remains available for provenance. Spark rejected its conflicting market rows. Use the soccer run for the walkthrough and lead with crowd calibration because the repeated-wallet count is zero. [Original candidate manifest](../datasets/demo/demo-2026-12-03/manifest.json)

The two publishes measured about 2,556 and 2,429 acknowledged fills per second on the demo laptop. Spark reported 111 UTC activity hours and 1,164,572.34 in observed traded value. All four Spark reads produced output SHA-256 `8825927834a75de49223e18f2d6cc2736212db3167931fe4a445a1b3df871fc0`. Use `git log -1 --format=%h -- datasets/demo/demo-2026-12-03-soccer/manifest.json` to identify the source commit.

## Example to verify

FC Augsburg's Yes token `104580667864184863393022802673224404441430296303466741409942406592914950986911` won on condition `0xa05b3096857a178b314fde0e827bca9a26c2e2d7ee0fed4eaa9ae2eb28a1af96`. Gamma recorded close at 2026-11-29 18:44:14 UTC. Final resolution at 18:45:49 UTC in block 98181645 matched the CLOB winner and payouts `[1000000, 0]`. The fill with suffix `:538` is a buy of 100 shares at 0.23 by wallet `0x70889280ab106f3e298cb0f6cff634a95dad0086` at 2026-11-28 10:08:37 UTC. [Market and time evidence](../datasets/demo/demo-2026-12-03-soccer/manifest.json)

## Integrated rehearsal

On 4 December 2026 in Vienna, Orlando's laptop first rehearsed Git revision `50305dcbd733faf89ff608058ffffad03e1ae5ab` using the frozen run `demo-2026-12-03-soccer`. Kafka 3.9.0, Spark 3.5.1 with Scala 2.12.18, Java 17.0.21.1 and Python 3.11.18, ClickHouse 24.8.14.39, and Grafana 11.2.0 with ClickHouse plugin 4.25.0 ran locally. MongoDB 8.0.38 and `pymongo==4.15.5` also round-tripped the frozen Augsburg lookup using the adapter's connection settings. The rehearsal used tracked Polygon enrichment, so it required no live Etherscan request. [Run manifest](../datasets/demo/demo-2026-12-03-soccer/manifest.json)

### Startup and replay

Run Compose from the repository root.

```sh
docker compose up -d --build --wait
```

The `demo-load` service verifies input hashes, seeds MongoDB with the tracked Polygon lookups, and aggregates the cached statuses for the run. It publishes to `trades-demo-2026-12-03-soccer`, uses Spark to compute six serving tables, and checks their logical row counts before Grafana starts. The loader creates missing ClickHouse tables and applies the precision migration if needed. Root Compose provides the same ClickHouse credentials to the server and Grafana. [Manual replay checks](../README.md#replay-and-compare-both-analyses)

Each startup replay can add another copy to Kafka. Spark deduplicates by the frozen record ID, and the dashboard queries use ClickHouse `FINAL` with the selected `run_id`. Inspect the loader's result with `docker compose logs demo-load`.

The automated startup was verified on the demo stack and on fresh isolated volumes. On the isolated second startup, Spark read 15,180 Kafka rows and retained 7,590 clean fills. The loader migrated all nine columns from the original ClickHouse schema and reproduced the same six result checksums and four Grafana panel responses.

### Verified results

The rehearsal topic `trades-orlando-rehearsal-20261204` acknowledged and reread 7,590 rows per publish. The restarted Spark process read 15,180 raw rows and retained the same 7,590 clean fills. Both Spark exports matched the six run-scoped ClickHouse `FINAL` result sets, which had identical checksums after the second load. Peyman's soccer notebook also ran from a clean Git export of the verified revision and confirmed the input checksums and all 50 shortlist lookups.

| ClickHouse result | Rows after each load |
|---|---:|
| Wallet ranking | 13 |
| Qualifying fills | 24 |
| Crowd observations | 25 |
| Calibration bins | 5 |
| Crowd summary | 1 |
| Hourly trade activity | 111 |

All four [Grafana panels](http://localhost:3000/d/oracle-polygon/oracle-of-polygon) matched their ClickHouse queries for this run over **21 November 15:00 UTC through 30 November 21:00 UTC**. The first hourly bucket includes one fill. Activity sums to 7,590 fills and 1,164,572.34 in observed traded value. Crowd calibration covers all 25 markets, with bin counts of 3, 13, 6, 2 and 1. The notebook and ClickHouse summary show 17 correct majority predictions out of 24, with one tie. No wallet qualified in multiple markets. Three of the 13 ranked wallets have verified lookups, and five qualifying fills have elapsed time from a prior observed inbound transfer. Augsburg fill `:538` has 33,232,784 elapsed seconds in ClickHouse. [Soccer notebook](../notebooks/02_spark_analytics_peyman.ipynb)

### Final dashboard and notebook cross-run

`git pull --ff-only origin main` found no newer remote revision. The demo laptop already had the final dashboard and notebook at `14cec41924aa503e9a20efe99454704adfc55ec1`. On that checkout with the MongoDB loader changes, `docker compose up -d --build --wait` ran once on fresh volumes for `demo-2026-12-03-soccer` using the regular service ports.

Before any notebook ran, MongoDB held all 51 exact frozen lookup records and its aggregation returned 51 `ok` statuses. The breakdown was 32 pUSD, 17 USDC.e and 2 USDC, including the separate Augsburg sample. Kafka acknowledged and reread 7,590 records. Spark retained all 7,590 clean fills, and all six ClickHouse result checksums matched the earlier rehearsal.

| Grafana panel | Verified result |
|---|---|
| Crowd summary | 17 of 24 correct (70.8%), one tie, 25 of 25 markets observed, zero missing or stale |
| Crowd calibration | Five bins with counts 3, 13, 6, 2 and 1. Mean prices and actual Yes rates match the underlying observations. |
| Repeated winner purchases | 13 ranked wallets and zero repeated qualifiers |
| Trade activity | 111 hourly windows totaling 7,590 fills |
| Qualifying fill drill-down | 24 fills, five with elapsed time, and 33,232,784 seconds in `seconds_since_inbound` for Augsburg fill `:538` |

All five panels matched their direct ClickHouse query results for the selected run and historical UTC window. Orlando executed all seven code cells in Fatih's notebook from the repository root in Python 3.11.15 against the same stack. The MongoDB aggregation, six ClickHouse reconciliations, and calibration plot passed. The notebook's upserts kept the same 51 cached records. After the rehearsal, the default Compose project resumed on its original volumes and produced the same 7,590 clean fills from 15,180 Kafka rows. [Results notebook](../notebooks/03_results_serving_fatih.ipynb) · [Grafana dashboard](http://localhost:3000/d/oracle-polygon/oracle-of-polygon)

## Original handoff messages

**Peyman**

> Please read `datasets/demo/demo-2026-12-03-soccer` using the README's Spark verification command. The run has 25 verified markets, 7,590 taker fills and 7,224 history rows. Both Kafka publishes returned 7,590 acknowledgements and both replay reads yielded 7,590 clean fills. Confirm the FC Augsburg winner and fill ending `:538` documented in Orlando's checklist. I measured 25 of 25 timely Yes prices from history and 17 of 25 from trades. Confirm the two analyses and send Fatih the run-scoped `wallet_shortlist.csv` with its row count. Please send me the completed result counts and the Spark-to-ClickHouse write command once you have tested it with Fatih.

**Fatih**

> Please try one Polygon lookup for the observed wallet `0x70889280ab106f3e298cb0f6cff634a95dad0086` from `demo-2026-12-03-soccer` and report its status. Once Peyman sends the shortlist, return one `wallet_enrichment.jsonl` row per requested wallet for that run, with counts by status. Please also send ClickHouse DDL and Grafana provisioning paths, MongoDB service settings and environment variable names, and the tested `pymongo` version. Verify the one-run dashboard counts with Peyman and me.
