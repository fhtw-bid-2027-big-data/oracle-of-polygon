# Orlando | Polymarket ingestion and demo laptop

Read [the integration schedule and dataset contract](../IMPLEMENTATION.md) and [shared agent instructions](../AGENTS.md). You own Polymarket adapters under `ingest/`, tracked input snapshots, replay, the shared runtime files and the sources notebook. Fatih owns the Polygon adapter. Receive service and package requirements from both teammates.

## To do

- [ ] **Wednesday, first hour.** Pin `pyspark==3.5.1` in the shared dependencies. Verify Spark 3.5.1 on your laptop using the Scala build and Kafka connector in the [demo runtime](../IMPLEMENTATION.md#demo-runtime). The registry check for `bitnami/spark:3.5` failed. Test an available 3.5.1 image and its master/worker commands, or run Spark 3.5.1 locally with Docker hosting Kafka. Read one replayed trade and send Peyman the working launch command and broker settings.
- [ ] Fix `ingest/gamma_producer.py`. It currently requests open markets, constructs a filtered list, publishes the original list and hardcodes the broker. Select resolved binary non-crypto Yes/No markets using verified winner, actual close time and scope evidence. Count and document exclusions. Read broker settings from the environment.
- [ ] Fetch Data API v2 trades by condition with a consistent taker-side policy. Follow the returned cursor to completion per market. Handle timeout, throttling and partial runs. Preserve both side and token identity, timestamps and a tested replay key. Check that multiple fills in one transaction survive.
- [ ] **Exchange by 16:30.** Commit the 3–5-market snapshot plus manifest. Give Peyman the files and one known outcome. Give Fatih several observed account wallet addresses. Check coverage around the calibration cutoff with Peyman and supply token price history if needed.
- [ ] Replay from the committed snapshot into local Kafka. Pair with Peyman and Fatih by 18:30 for a real Grafana count. Coordinate MongoDB and ClickHouse service settings with Fatih.
- [ ] **Thursday.** Expand the scope only while preserving complete, replayable inputs. Commit the final bounded dataset. Collect Fatih's enrichment files and Peyman's shortlist into the same snapshot. Record file counts/checksums. Write the executable sources notebook with provenance, versions, raw statistics and collection limits.
- [ ] **Freeze.** On your demo laptop, reproduce both analyses using the repository inputs, record the working commit and commands, and stage dependencies before the rehearsal.

## Prompts to paste into your agent in order

**1. Source sample and runtime**

> Read AGENTS.md, IMPLEMENTATION.md and docs/orlando.md on main. Implement my first ingestion milestone. Inspect the existing Gamma producer and Compose configuration. Verify a usable local Spark/Kafka combination. Build a repeatable collector for a small verified sample of resolved non-crypto Yes/No markets and complete Data API v2 trades. Save the real files and manifest under datasets/demo using the shared fields. Exercise it on one market first. Give me the exact commands, counts, real sample location and example fields to send Peyman and Fatih. Mark unresolved API coverage explicitly.

**2. Replay and expand**

> Use the agreed snapshot with original UTC trade times. Implement Kafka replay and resumable collection. Verify replay identity on two legitimate fills sharing a transaction and a repeated input record. Check price-observation coverage with Peyman's cutoff and add a consistent historical price source if needed. Show the difference between the small integration sample and final sample in their manifests. Report the reproducible run command and what you tested on this machine.

**3. Freeze and demonstrate**

> Integrate the teammates' delivered interfaces on my laptop, respecting ownership in AGENTS.md. Run from tracked inputs twice and compare the logical totals for both analyses. Document the real versions, commands, input hashes, source quality and observed results in my sources notebook and run instructions. Identify any missing artifact by name and owner. Give me a concise Friday demo sequence.

**Message to relay:** “Peyman and Fatih, snapshot [ID] is at [commit/path]. It has [M] markets and [T] taker-side trade rows. Market [condition] resolved to [token]. Use [command] to inspect it. Price coverage is [summary]. Please confirm one joined trade and one wallet lookup.”
