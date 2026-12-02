# Peyman | Spark analytics

Read [the rules and schedule](../IMPLEMENTATION.md) and [shared agent instructions](../AGENTS.md). Own `spark/` and the executable analytics notebook. Coordinate the ClickHouse writer with Fatih and runtime/package versions with Orlando.

## To do

- [x] Verify wallet ranking, crowd calibration, majority accuracy and enrichment joins on local Spark 3.5.1. The main fixture gives 2 qualifying markets from 3 fills. The 60–80% bin has 2 markets, a mean Yes price of 0.70 and an actual Yes rate of 0.50. The edge fixture also passed. [Executed notebook](../spark/peyman.ipynb)
- [x] Save example rows and keys for Fatih's five result tables. The notebook checks every field, including nullable enrichment and the four empty bins. [Output examples](../datasets/fixtures/spark-output-examples.json)
- [x] Document the producer contract and spot-check its field mapping on one real market. Spark read two normalized taker fills and one price-history row. [Producer handoff](orlando-producer.md)
- [ ] **Shortlist.** Implement and test `wallet_shortlist.csv` on clean fixture fills. Include `run_id`, normalized wallet, distinct markets, observed traded value and selection reason. Select up to 50 by distinct markets descending, traded value descending, then wallet ascending. Send Fatih the first real shortlist and refresh it for Thursday's snapshot.
- [ ] **Real snapshot.** Load the trade parts listed in Orlando's manifest, including compressed parts when present. Use its `analysis_rules` and `crowd_price_source`. With Orlando, verify one condition/token/winner join, actual close and resolution evidence, a real shared-hash pair, duplicate and unmatched counts, and Yes-price coverage at the cutoff. [Producer handoff](orlando-producer.md)
- [ ] **Kafka and ClickHouse.** With Orlando, verify the agreed connector reads one trade from his broker. With Fatih, implement the checkpointed Kafka read with headers enabled, filter on the `run_id` header and decode values using `from_json` and `TRADE_SCHEMA`. Use `foreachBatch` with a retry-safe sink. Materialize the complete run, retain conflicting payloads, join the static market dimension and deduplicate across batches before scoring. Verify a restart and a second full replay on Orlando's laptop. [Demo runtime](../IMPLEMENTATION.md#demo-runtime)
- [ ] **Trade activity.** Agree the window length and ClickHouse key with Fatih. Implement the separate event-time table using clean distinct fills, UTC window boundaries, count and traded value (`price × shares`). Give Fatih a fixture row and verify the counts after replay.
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
| Missing integration outputs | Streaming ingestion/sink, event-time windows, shortlist CSV and real enrichment coverage are assigned above. Local enrichment now normalizes keys, preserves statuses and checks missing, earlier, equal and later transfers. |
| Notebook runtime and coverage | The previous saved output showed Spark 4.3.0 and a local Windows path. The notebook was rerun on Spark 3.5.1 with Python 3.11 and Java 17. Tests cover nonfinite values, the long token ID, bin edges, ranking ties, an empty ranking, settlement rows and the exported examples. |

## Prompts to paste into your agent in order

**1. Build the shortlist on the fixture**

> Read AGENTS.md, IMPLEMENTATION.md and docs/peyman.md. Use the existing clean fills to implement and test the shortlist export. Show the selection order and an example CSV row for Fatih.

**2. Integrate real inputs and produce the shortlist**

> Process Orlando's supplied snapshot using the shared market/token contract and real UTC timestamps. Reuse the transformations with Spark Structured Streaming reading Kafka and a static resolved-market snapshot. Publish the scoped wallet shortlist for Fatih. Report input/duplicate/unmatched/clean counts, repeated-wallet overlap, price coverage and any data you need Orlando to provide. Agree the ClickHouse sink keys with Fatih, then test one real replay.

**3. Verify and explain the final run**

> Use the agreed final snapshot and Fatih's enrichment. Verify left-join cardinality and cache coverage. Publish wallet rankings, underlying qualifying fills, crowd observations, calibration bins and volume. Reproduce the counts after replay. Write an executable analytics notebook showing an actual wallet example or an empty result, majority accuracy, calibration, sample sizes and limitations. Give me the commands and expected totals to send Fatih and Orlando.

**Message to relay:** “Fatih, please enrich [path, run ID, commit]. There are [N] unique wallets selected by [rule]. Return one row for every address, including empty/error results, by [time]. Orlando, [X/Y] markets have a valid price at the cutoff. I need [specific missing evidence or price period].”
