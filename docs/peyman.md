# Peyman | Spark analytics

Read [the rules and schedule](../IMPLEMENTATION.md) and [shared agent instructions](../AGENTS.md). Own `spark/` and the executable analytics notebook. Coordinate the ClickHouse writer with Fatih and runtime/package versions with Orlando.

## To do

- [ ] **Start now.** Build a hand-calculated fixture using the examples in the plan. Send Fatih example output rows and types immediately. Agree on results keyed by run ID plus wallet (ranking), run ID plus record ID (evidence), run ID plus condition (crowd observations), and run ID plus price bin (calibration). Use a separate table for replayed trade counts/volume per event-time window.
- [ ] **Ask Orlando** for condition and token IDs, winner, actual close UTC, resolution evidence and trade/price rows spanning the cutoff. Parse the same typed payload from file fixtures and Kafka. Quarantine invalid rows, measure duplicates and unmatched joins, and retain two real fills that share a transaction hash.
- [ ] Implement the primary ranking, including losing and other eligible markets in the participation denominator. Show the qualifying fills and deterministic tie-break. Test exact price and time boundaries, an unmatched wallet lookup and multiple hits in a single market.
- [ ] Implement the backup immediately. Align observations to the Yes token and exclude post-cutoff, stale and settlement prices. Keep one observation per eligible market and report exclusions, majority ties, observed success by bucket and sample sizes. Verify both numeric examples from the plan.
- [ ] **Ask Fatih** to confirm the proposed output columns against his DDL. Wednesday by 18:30, send him the real shortlist derived from distinct markets and volume. Help demonstrate a real Kafka read and ClickHouse write on Orlando's laptop.
- [ ] **Thursday morning.** Recalculate the shortlist for Orlando's chosen final snapshot and request matching enrichment from Fatih. Left-join by normalized wallet and run. Show time since observed inbound collateral at each qualifying trade where known. Keep the ranking comparable for wallets outside the lookup cohort.
- [ ] Publish results for Fatih. Check that ranked wallet counts survive enrichment, evidence rows reconcile to scores, and calibration bin counts sum to eligible observations. Run a second replay with the team. Document both analyses and what the sample can support, even if few wallets qualify.

## Prompts to paste into your agent in order

**1. Fixture and both calculations**

> Read AGENTS.md, IMPLEMENTATION.md and docs/peyman.md. Implement the two analyses as typed PySpark transformations runnable against a shared file fixture. Hand-calculate the expected outputs before running them. Include price/time boundaries, repeat fills in one market, an unknown wallet and a missing eligible quote. Return example input and output rows with types and keys for Fatih, plus commands and actual check results. Use the agreed rule-based ranking.

**2. Integrate real inputs and produce the shortlist**

> Process Orlando's supplied snapshot using the shared market/token contract and real UTC timestamps. Reuse the transformations with Spark Structured Streaming reading Kafka and a static resolved-market snapshot. Publish the scoped wallet shortlist for Fatih. Report input/duplicate/unmatched/clean counts, repeated-wallet overlap, price coverage and any data you need Orlando to provide. Agree the ClickHouse sink keys with Fatih, then test one real replay.

**3. Verify and explain the final run**

> Use the agreed final snapshot and Fatih's enrichment. Verify left-join cardinality and cache coverage. Publish wallet rankings, underlying qualifying fills, crowd observations, calibration bins and volume. Reproduce the counts after replay. Write an executable analytics notebook showing an actual wallet example or an empty result, majority accuracy, calibration, sample sizes and limitations. Give me the commands and expected totals to send Fatih and Orlando.

**Message to relay:** “Fatih, please enrich [path, run ID, commit]. There are [N] unique wallets selected by [rule]. Return one row for every address, including empty/error results, by [time]. Orlando, [X/Y] markets have a valid price at the cutoff. I need [specific missing evidence or price period].”
