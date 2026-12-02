# Orlando | Polymarket ingestion and demo laptop

Read [the integration schedule and dataset contract](../IMPLEMENTATION.md) and [shared agent instructions](../AGENTS.md). You own Polymarket adapters under `ingest/`, tracked input snapshots, replay, the shared runtime files and the sources notebook. Fatih owns the Polygon adapter. Receive service and package requirements from both teammates.

## To do

- [x] Document the local Spark 3.5.1 setup with Java 17 and a Python 3.11 `.venv`. The repository includes `.env.example` and ignores `.env`, `.venv/` and `venv/`. [Setup commands](../README.md) · [Ignore rules](../.gitignore)
- [x] Prototype the API reads. The Gamma script sends its category-filtered list of open markets to Kafka. The trade script requests a single page of up to 100 trades per token and prints the count. [Gamma prototype](../ingest/gamma_producer.py) · [Trade prototype](../ingest/data_producer.py)
- [ ] **Demo runtime.** Pin `pyspark==3.5.1` in the shared requirements. The registry returned no manifest for `bitnami/spark:3.5`, which is still configured for both Spark services. Choose a working 3.5.1 image and verify its launch commands, or run PySpark locally with Kafka in Docker. Read one replayed trade on your laptop and send Peyman the launch command and broker settings. [Shared requirements](../requirements.txt) · [Scala build and Kafka connector](../IMPLEMENTATION.md#demo-runtime)
  - Peyman's local fixture replay passed on Spark 3.5.1 with the Scala 2.12 connector, Java 17, Python 3.11 and Kafka 3.9.0. On the fixture, a Spark restart kept 10 raw rows. A second publish gave 20 raw rows and the same 7 clean fills. [Peyman's replay check](peyman.md#read-a-kafka-replay)
- [ ] **Markets.** Extend the Gamma prototype to collect closed, resolved, non-crypto Yes/No markets. Write the static `markets.jsonl` with verified token IDs and times. Record evidence for scope, winner, actual trading close and resolution, plus exclusions. [Producer contract](orlando-producer.md#1-build-the-market-dimension)
- [ ] **Trades.** Extend the trade prototype to fetch both tokens and sides by condition with `taker_only=true`. Follow cursors to completion, handle throttling and resume safely after a timeout. Write normalized fills with historical UTC times and stable occurrence IDs. Verify two fills sharing a real transaction hash survive a retry and replay. [Fill fields and ID rules](orlando-producer.md#2-collect-fills-and-assign-replay-ids)
- [ ] **Exchange by 16:30.** Commit 3–5 real markets under `datasets/demo/<run_id>/` with the manifest, counts and hashes. Give Peyman one verified winner and the cutoff coverage. If using price history, supply it for the whole cohort and set `crowd_price_source`. Give Fatih several normalized wallets. [Snapshot handoff](orlando-producer.md#4-freeze-replay-and-hand-off)
- [ ] **Kafka replay.** Read `KAFKA_BOOTSTRAP` from the environment. Replay the frozen trades with their agreed key, `run_id` header and historical event time. Check broker acknowledgements and retained row count. Pair with Peyman and Fatih by 18:30 for a real Kafka-to-Grafana count. [Replay contract](orlando-producer.md#4-freeze-replay-and-hand-off)
- [ ] **Kafka retention.** Set `message.timestamp.type=LogAppendTime` on the replay topic before the first publish. Keep the original `trade_utc` in each payload. On the demo broker, replay trades older than seven days and confirm the acknowledged rows are still readable after a retention check and a Spark restart. Verify the original UTC activity windows. [Kafka 3.9 topic settings](https://kafka.apache.org/39/configuration/topic-level-configs/)
  - Peyman's local Kafka 3.9.0 test published the same 10 historical fixture rows to two topics with seven-day retention. After cleanup and a broker restart, the `LogAppendTime` topic retained all 10 with unchanged payloads. The `CreateTime` control retained zero. Both a fresh Spark read and a checkpoint resume produced 7 clean fills, the expected ranking and calibration, and the same five historical UTC activity windows totaling 22.97. [Fixture output examples](../datasets/fixtures/spark-output-examples.json)
- [ ] **Demo services.** Add Fatih's MongoDB service and his connection and database variables to `.env.example`. Add the tested `pymongo` version to the shared requirements and verify a clean install. The key template now uses `ETHERSCAN_API_KEY` for Polygon lookups. Integrate Fatih's ClickHouse DDL and Grafana provisioning and verify that the tables, datasource and panels load on your laptop. [Compose](../docker-compose.yml) · [Environment template](../.env.example)
- [ ] **Thursday.** Expand the scope only while preserving complete, replayable inputs. Commit the final bounded dataset. Collect Fatih's enrichment files and Peyman's shortlist into the same snapshot. Record file counts/checksums. Write the executable sources notebook with provenance, versions, raw statistics and collection limits.
- [ ] **Freeze.** On your demo laptop, reproduce both analyses using the repository inputs, record the working commit and commands, and stage dependencies before the rehearsal.

## Prompts to paste into your agent in order

**1. Source sample and runtime**

> Read AGENTS.md, IMPLEMENTATION.md and docs/orlando-producer.md on main. Verify Spark 3.5.1 reads from Kafka on my laptop. Extend the Gamma and trade prototypes to collect resolved non-crypto Yes/No markets and complete Data API v2 trades. Start with one market, then save the 3–5-market sample and manifest under datasets/demo. Give me the commands, counts, sample path, known gaps and example fields to send Peyman and Fatih.

**2. Replay and expand**

> Use the agreed snapshot with original UTC trade times. Implement Kafka replay and resumable collection. Verify replay identity on two legitimate fills sharing a transaction and a repeated input record. Check price-observation coverage with Peyman's cutoff and add a consistent historical price source if needed. Show the difference between the small integration sample and final sample in their manifests. Report the reproducible run command and what you tested on this machine.

**3. Freeze and demonstrate**

> Integrate the teammates' delivered interfaces on my laptop, respecting ownership in AGENTS.md. Run from tracked inputs twice and compare the logical totals for both analyses. Document the real versions, commands, input hashes, source quality and observed results in my sources notebook and run instructions. Identify any missing artifact by name and owner. Give me a concise Friday demo sequence.

**Message to relay:** “Peyman and Fatih, snapshot [ID] is at [commit/path]. It has [M] markets and [T] taker-side trade rows. Market [condition] resolved to [token]. Use [command] to inspect it. Price coverage is [summary]. Please confirm one joined trade and one wallet lookup.”
