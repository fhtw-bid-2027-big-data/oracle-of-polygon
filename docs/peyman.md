# Peyman | Spark analytics

Read [the rules and schedule](../IMPLEMENTATION.md) and [shared agent instructions](../AGENTS.md). Own `spark/` and the executable analytics notebook. Coordinate the ClickHouse writer with Fatih and runtime/package versions with Orlando.

## To do

- [x] Verify the hand-calculated wallet and crowd results on local Spark. Exercise the separate edge fixture and compare every published row with Fatih's examples. [Executable notebook](../spark/peyman.ipynb) · [Edge fixture](../datasets/fixtures/edges/manifest.json)
- [ ] **Ask Orlando** for condition and token IDs, winner, actual close UTC, resolution evidence, the run's analysis rules and trade/price rows spanning the cutoff. Verify a real shared-hash pair, duplicates and unmatched joins. Use the agreed [Spark 3.5.1 demo runtime](../IMPLEMENTATION.md#demo-runtime) for the notebook and Kafka consumer. Verify the connector against Orlando's broker during the first replay.
- [ ] **Peyman + Fatih, Wednesday integration.** Implement the Kafka Structured Streaming read with headers enabled, filter the `run_id` header and decode each value using `from_json` and `TRADE_SCHEMA`. Checkpoint the query and use `foreachBatch` with a retry-safe sink. Materialize the complete run, retain conflicting payloads for investigation, join the static market dimension and deduplicate across batches before scoring. Verify a restarted batch and a second whole replay on Orlando's laptop.
- [ ] **Peyman + Fatih.** Agree the window length and ClickHouse key, then implement the separate event-time activity table using clean distinct fills, UTC window boundaries, count and traded value (`price × shares`). Add its example row and verify the counts after replay.
- [ ] **Peyman, Wednesday shortlist.** Implement `wallet_shortlist.csv` with `run_id`, normalized wallet, distinct markets, observed traded value and selection reason. Select up to 50 wallets by distinct markets descending, value descending, then wallet ascending. Send Fatih the first real shortlist and refresh it for Thursday's frozen snapshot.
- [ ] **Ask Fatih** to confirm the DDL and Grafana queries against the output examples. Scope to one run and order the ranking by `qualifying_markets DESC, qualifying_spend DESC, wallet ASC`. Accept all five bins and nullable rates, fixed-point spend and nullable lookup/age fields. Pair on one Kafka-to-ClickHouse count.
- [ ] **Thursday enrichment.** Apply the tested left joins to Fatih's real seven-field enrichment file. Confirm his lookup-status vocabulary, report requested/matched/empty/failed coverage for the shortlist, reconcile one row per requested wallet and verify that the ranked-wallet and evidence keys survive the join. Publish the evidence with elapsed seconds for verified, preceding transfers.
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

**1. Fixture and both calculations**

> Read AGENTS.md, IMPLEMENTATION.md and docs/peyman.md. Implement the two analyses as typed PySpark transformations runnable against a shared file fixture. Hand-calculate the expected outputs before running them. Include price/time boundaries, repeat fills in one market, an unknown wallet and a missing eligible quote. Return example input and output rows with types and keys for Fatih, plus commands and actual check results. Use the agreed rule-based ranking.

**2. Integrate real inputs and produce the shortlist**

> Process Orlando's supplied snapshot using the shared market/token contract and real UTC timestamps. Reuse the transformations with Spark Structured Streaming reading Kafka and a static resolved-market snapshot. Publish the scoped wallet shortlist for Fatih. Report input/duplicate/unmatched/clean counts, repeated-wallet overlap, price coverage and any data you need Orlando to provide. Agree the ClickHouse sink keys with Fatih, then test one real replay.

**3. Verify and explain the final run**

> Use the agreed final snapshot and Fatih's enrichment. Verify left-join cardinality and cache coverage. Publish wallet rankings, underlying qualifying fills, crowd observations, calibration bins and volume. Reproduce the counts after replay. Write an executable analytics notebook showing an actual wallet example or an empty result, majority accuracy, calibration, sample sizes and limitations. Give me the commands and expected totals to send Fatih and Orlando.

**Message to relay:** “Fatih, please enrich [path, run ID, commit]. There are [N] unique wallets selected by [rule]. Return one row for every address, including empty/error results, by [time]. Orlando, [X/Y] markets have a valid price at the cutoff. I need [specific missing evidence or price period].”
