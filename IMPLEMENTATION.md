# Oracle of Polygon | Friday implementation plan

**Finish Thursday 3 December 2026 at 18:00. Rehearse at 19:00. Demonstrate Friday 4 December at 09:00.** All times are Vienna time. Each person develops on their own laptop. Orlando's laptop runs the integrated demo from the frozen commit on `main`.

| Owner | Implementation | Start here |
|---|---|---|
| Orlando | Polymarket sources, snapshot, Kafka replay, shared runtime | [Checklist and prompts](docs/orlando.md) |
| Peyman | Spark ingestion, quality checks, wallet ranking and crowd calibration | [Checklist and prompts](docs/peyman.md) |
| Fatih | Polygon enrichment, MongoDB cache, ClickHouse, Grafana and demo walkthrough | [Checklist and prompts](docs/fatih.md) |

## Demo runtime

Start the integrated demo with `docker compose up -d --build --wait` from the repository root. Compose replays the frozen snapshot through Kafka and Spark, loads ClickHouse, and starts Grafana after the load completes. The setup below also applies to manual development and replay checks. [Quick start](README.md#start-the-demo) · [Verified rehearsal](docs/orlando.md#integrated-rehearsal)

Use **Apache Spark 3.5.1** for development and the Friday demo. Install `pyspark==3.5.1` and use the Scala 2.12 build (tested with Scala 2.12.18), Java 17 and Python 3.11. Peyman's saved notebook passed both fixtures on this stack. [Executed notebook](spark/peyman.ipynb)

For Structured Streaming from Kafka, launch Spark with `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`. Orlando owns the runtime pins and the first end-to-end replay on the demo laptop. [Kafka connector artifact](https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.pom)

## What we will show

**Primary question.** Which wallets repeatedly bought the eventual winning token cheaply and early in resolved, non-crypto prediction markets? Show the ranking and the actual qualifying fills for one wallet. These are retrospective patterns. Possible explanations include luck, skill, trading on both sides and public information. Insider access cannot be established from these records.

**Backup question.** How reliable was the crowd's price before an outcome became known? Build this analysis in parallel and demonstrate it even when the wallet ranking has strong examples. If repeated signals are absent, report the observed count and lead the demo with the crowd result. Preserve the thresholds used for the run.

The [original proposal](PLAN.md) explains the topic. This plan reflects the team's later decisions on machines, Git-hosted data and rule-based analysis. The lecturer indicated ML can be omitted. The written rubric lists ML among the components that affect points. Focus implementation time on Spark, replay and the two results. Positions, attribution of funding sources, clustering linked wallets and continuous live polling are extensions after the demo is reproducible.

## Parallel timeline and handoffs

The times below are proposed coordination targets, starting Wednesday afternoon. At each **exchange**, the receiver requests the named artifact. The sender gives the commit, repository path, run ID, counts, known exclusions and command to read it. The receiver opens it on their laptop and confirms a row count or expected result. A file on someone's machine is still a pending handoff.

| Vienna time | Communication and data exchange | Evidence to merge into main |
|---|---|---|
| Wed 2 Dec, now–15:15 | **All meet.** Agree on the columns below and one run ID. **Peyman asks Orlando** for one market, matching trades and a real wallet address. **Fatih asks Peyman** for example score and calibration rows. Orlando starts real collection, Peyman builds a hand-calculated fixture, Fatih starts DDL and panels from the examples. | Shared schema and small labeled development fixture. Orlando checks Docker on the demo laptop and Fatih tests Etherscan access with his own key. |
| Wed 16:30 | **Orlando → Peyman and Fatih.** Publish 3–5 resolved Yes/No markets, complete paginated trades for the sample, a few wallet addresses and a manifest. **Peyman asks for older prices** immediately if the trades miss the calibration cutoff. | All three read the same sample from Git. Peyman verifies token/winner joins. Fatih reports a real transfer result or the precise lookup failure. |
| Wed 18:30 | **Peyman → Fatih.** Send a first real wallet shortlist and versioned result columns. **Peyman + Fatih → Orlando.** Pair on one Kafka → Spark → ClickHouse trade count and open the Grafana panel on Orlando's laptop. | Merge the producers, consumer, sink and first panel in small working increments. Compare the panel count with the snapshot. Record exact startup and replay commands. |
| Thu 3 Dec, 10:00 | **Peyman asks Orlando** for the expanded frozen input candidate. Aim for 25–50 eligible markets across a stated period if complete collection and storage allow. Check repeat-wallet overlap and price coverage. **Fatih asks Peyman** for a refreshed shortlist from this run. | Publish a new run ID, manifest and exclusions. Work from the largest verified sample if expansion overruns. Report the selection rule and actual size. |
| Thu 12:00 | **Fatih → Peyman.** Return one enrichment row per requested wallet including failed or empty lookups. **Peyman → Fatih.** Return both real analyses, supporting rows and expected totals. | Left join preserves all ranked wallets. Grafana reads both outputs for the same run. Count included/excluded markets and enrichment coverage. |
| Thu 15:00–16:00 | **All on Orlando's laptop.** Replay from tracked inputs twice. Compare source counts, cleaned trades, unique markets, scores and bin counts. A teammate runs each other's notebook from the documented steps. | Fix integration issues. End data expansion at 16:00. Record observations, including an empty qualifying ranking if that is the result. |
| Thu 18:00 | **Freeze.** Orlando records the exact main commit and run ID. Peyman verifies both results. Fatih verifies panels, executable documentation and demo time range. | One Git checkout contains all inputs used, setup instructions and reproducible analysis. Stage the runtime, connectors and dashboard plugin on the demo laptop. |
| Thu 19:00 / Fri 4 Dec, 08:15 | Rehearse Thursday. On Friday, open the frozen run, check services and Grafana, and keep the executed notebooks and persisted output available. | At 09:00 demonstrate data collection/replay (Orlando), features and evidence (Peyman), enrichment, crowd chart and limitations (Fatih). Prepare a 10-minute core walkthrough with additional drill-down ready. |

## Dataset contract

Use tracked `datasets/fixtures/` for the tiny development example and `datasets/demo/<run_id>/` for the real frozen inputs. The existing ignore rules cover `data/` and `*.parquet`. JSON Lines or gzipped JSON Lines in the tracked directory can travel through ordinary Git. Use compressed parts for larger trade files. Keep scratch downloads and checkpoints in ignored local storage. Verify a fresh checkout contains every file the final notebooks read.

| Snapshot file | Grain and fields exchanged |
|---|---|
| `manifest.json` | Run ID, UTC retrieval time, source routes and filters without secrets, selection period, pagination completion by market, file names, row counts, hashes, units and exclusions. Record `dataset_kind` (fixture or real), `analysis_rules` and `crowd_price_source`. |
| `markets.jsonl` | One row per condition. String `condition_id`, question, scope evidence/tag, `yes_token_id`, `no_token_id`, verified `winner_token_id`, actual `close_utc`, `resolved_utc`. Exclude void, ambiguous and unsupported outcomes. Preserve source evidence for the winner and timestamps. |
| `trades.jsonl` | One row per observed fill on the chosen taker side. String IDs, normalized `wallet`, `condition_id`, `token_id`, `side`, `price` (0–1), `size` (shares), `trade_utc`, transaction hash when present, and stable `record_id` for replay. A transaction can contain several fills. Validate the identity rule against real examples. |
| `prices.jsonl` | If the run uses price history, Orlando collects it for the Yes token of every eligible market. Include UTC observation time, price, price source and settlement flag. Use one crowd price source per run. |
| `wallet_shortlist.csv` | Peyman sends Fatih one normalized wallet per row with run ID, distinct markets, observed traded value and selection reason. Prioritize wallets active in multiple markets, then traded value, with wallet address breaking ties. Target up to 50. |
| `wallet_enrichment.jsonl` | Fatih returns run ID, wallet, chain ID, earliest observed qualifying inbound transfer UTC or null, collateral contract/evidence reference and lookup status. A successful empty lookup and a request error have distinct statuses. |

**Processing path.** Orlando replays the frozen trades to Kafka with original event timestamps. Peyman parses them using an explicit Spark schema and joins to the frozen market dimension by condition and token. Materialize clean trades before computing final run-wide scores or calibration. Fatih supplies ClickHouse table definitions and Grafana queries. Peyman and Fatih jointly check the sink's replay behavior. Wallet enrichment can arrive after the initial scoring run.

## Rules and acceptance checks

- **Wallet ranking.** A qualifying BUY of the eventual winning token must precede resolution. The default thresholds are price ≤ 0.30 and at least 24 hours before actual trading close. Count distinct qualifying markets per wallet. Rank by this count descending, then total qualifying spend descending (`price × shares`), then wallet address ascending. Show all markets traded, qualifying fill count, spend and the drill-down rows. Call a pattern repeated from two distinct qualifying markets by default. A wallet can trade both outcomes. This rule describes purchases and cannot establish net profit.
- **Wisdom of the crowd.** Use the cutoff and freshness window in the run manifest. Both default to 24 hours, so the eligible window runs from 48 to 24 hours before actual close, inclusive. For each market take the latest valid Yes observation strictly before resolution, excluding settlement rows. At equal timestamps choose the lowest `record_id` in string order. Count markets with missing or stale prices. Show all five 20-point bins, including 1.0 in the last bin. Each bin shows the market count, mean Yes price and actual Yes rate. Empty bins have count 0 and null rates. For majority accuracy compare the price with the actual winner and report exactly 0.50 separately as a tie.
- **Polygon.** Use the Polymarket account wallet as the lookup key on Polygon mainnet. For smart wallets, query qualifying incoming ERC-20 collateral transfers using Etherscan V2, `chainid=137`, `action=tokentx`. Check direction, positive value and the contract valid for the historical period. Calculate elapsed time at the trade only when the observed transfer precedes it. Missing enrichment leaves the wallet's base ranking intact. Report coverage of the selected cohort. Cache documents in MongoDB using chain, address and lookup definition, and aggregate lookup statuses for the notebook.
- **Hand-calculated fixture.** Include a repeated winner in two markets, multiple fills in one market, a replayed record, two legitimate fills in one transaction, a missing wallet lookup, a late trade and a market missing a timely quote. Verify inclusive 30¢/24-hour boundaries. Example: two qualifying fills of 10 shares at 0.20 in one market and one of 20 shares at 0.30 in a second give two markets and 10 units of qualifying spend. Two markets at Yes prices 0.62 and 0.78 with one actual Yes give a bin count of two, mean price 0.70 and actual Yes rate 0.50.
- **Delivery.** Executable notebooks include source provenance, versions, setup, run order, quality counts, actual findings and limitations. Use measured rows/bytes for volume, event/replay rates for velocity, API shapes for variety, duplicates/coverage for veracity and the two questions for value. Identify each of the four layers in the walkthrough. The parent spec and course-export copy give different talk lengths. The 10-minute rehearsal is a planning choice.

## Course code and evidence

Course materials can be used as references. The demo must use project-local code and tracked inputs.

- Final rubric, pp. 3–4 of `BDAnalytics-FinalProject-Specification.pdf`. The two independent data providers are Polymarket and Polygon chain history via Etherscan. The local review `project-analysis.pdf`, pp. 2–4, discusses smart wallets, cohort selection and database use.
- Course 4 Structured Streaming, pp. 26–32, and [the streaming notebook](../04-spark_streaming/04-spark_streaming/streaming/2_stream.ipynb) show how to develop on static data and restart a stream from a checkpoint.
- For Kafka input, adapt cells 8, 21 and 22 of [the Kafka streaming notebook](../05-spark_streaming_sink/05-spark_streaming_sink/kafka_streaming/2a_streaming_kafka.ipynb). They read the topic, define a Spark schema and decode JSON with `from_json`.
- For the trade-to-market join, see Course 5, p. 14, and cells 20 and 23 of [the music stream notebook](../05-spark_streaming_sink/05-spark_streaming_sink/sink_streaming/3-music_log_streams.ipynb). The example loads a static genre table and joins it to streamed tracks. Use the same pattern with verified market outcomes and streamed trades.
- For the database write, cells 16 and 20 of [the streaming sink notebook](../05-spark_streaming_sink/05-spark_streaming_sink/sink_streaming/2-sink-stream.ipynb) show how to pass each micro-batch to a writer with `foreachBatch`. Use the Course 7 ClickHouse writer below for the project sink.
- Course 7 slides, pp. 9–12, and `BIF-DUA-5-WS2026-BIGDA-EN_2026122_1316/18_Course 7 Visualization  on-premise vs cloud/2_codelab 7 - clickhouse  grafana.imscc`. Open the archive's `07_clickhouse_grafana_demo/` for infrastructure, stream-to-sink and dashboard notebooks, DDL and Grafana provisioning. Adapt broker addresses, connector versions, event times and restart behavior to this project.
- Official API references: [Polymarket trades](https://docs.polymarket.com/api-reference/feeds/list-trades), [resolution state](https://docs.polymarket.com/api-reference/markets/get-resolution-state), [price history](https://docs.polymarket.com/api-reference/markets/get-a-tokens-price-history), [Etherscan token transfers](https://docs.etherscan.io/api-reference/endpoint/tokentx), [rate limits](https://docs.etherscan.io/rate-limits).
