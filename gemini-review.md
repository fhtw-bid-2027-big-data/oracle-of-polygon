
## 2. Spark Implementation Review (`spark/analytics.py` & `spark/peyman.ipynb`)

### What Works Well
- Core batch logic for the fixture is clean, concise, and reproduces both hand-calculated examples in [IMPLEMENTATION.md](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/IMPLEMENTATION.md#L54) (`wallet_ranking` = 2 markets / 3 fills / 10.0 spend; `crowd_calibration` = 2 markets / 0.70 mean Yes price / 0.50 Yes rate; plus `prices_history` mode).
- Verified via PySpark that `NaN` / `±Inf` in `price` and `size` are properly rejected, exact 0.2/0.4/0.6/0.8/1.0 bin edges map cleanly into bins `0..4` with `1.0` in bin `4`, `yes_price == 0.50` is properly counted as a majority tie and excluded from `majority_accuracy`, and `is_settlement=True` rows are quarantined/excluded.
- String token IDs survive >64-bit decimal precision (`school` token ID in fixture), and `wallet`/`side` normalization works properly.

---

### Issues Found — Bugs & Data Integrity Risks in `spark/analytics.py`

1. **`prepare_markets` never validates `scope_tag` (crypto markets pass through)** — [analytics.py](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/analytics.py#L40-L54)
   - `MARKET_SCHEMA` includes `scope_tag`, and [orlando-producer.md](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/docs/orlando-producer.md#L21) / [IMPLEMENTATION.md](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/IMPLEMENTATION.md#L13) specify `scope_tag == "non_crypto"`, but `prepare_markets` never filters on it. Verified in PySpark: rows with `scope_tag="crypto"` or `null` survive into both analyses.

2. **`prepare_markets` does not deduplicate `condition_id` → trade fan-out & double-counting** — [analytics.py](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/analytics.py#L40-L54), [analytics.py](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/analytics.py#L79-L82)
   - If `markets.jsonl` contains two rows for the same `condition_id`, `prepare_markets` keeps both. Verified in PySpark: joining `valid_trades` to `market_tokens` duplicates every fill for that condition—violating the `(run_id, record_id)` key, doubling `qualifying_fills` and `qualifying_spend`, and inflating `eligible_markets` in `crowd_calibration`.

3. **Post-resolution trade leakage in `wallet_ranking`** — [analytics.py](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/analytics.py#L97-L102)
   - `crowd_calibration` explicitly requires `observation_utc < resolved_utc` ([analytics.py](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/analytics.py#L147)), but `wallet_ranking` only checks `trade_utc <= cutoff_utc` and `prepare_markets` does not enforce `close_utc <= resolved_utc`. Verified in PySpark: if a market resolved early (`resolved_utc < cutoff_utc`), a post-resolution buy passes as a qualifying "early" fill. Add `trade_utc < resolved_utc` (and validate `close_utc <= resolved_utc` or handle early resolution explicitly).

4. **Silent, non-deterministic resolution of conflicting duplicate `record_id`s** — [analytics.py](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/analytics.py#L81) & [analytics.py](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/analytics.py#L133-L149)
   - [orlando-producer.md](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/docs/orlando-producer.md#L44) requires investigating conflicting payloads for the same `(run_id, record_id)` (and [L58](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/docs/orlando-producer.md#L58) requires verifying overlapping price-history requests agree).
   - In `prepare_trades`, `dropDuplicates(["run_id", "record_id"])` silently picks an arbitrary row when two rows share `record_id` with different prices/sizes (verified in PySpark). Similarly, if one duplicate copy is invalid and another is valid, `valid` filters before dedupe, so `replays` misses the collision.
   - In `crowd_calibration` (`prices` mode), `prices` is not deduplicated at all, nor are conflicting duplicate `record_id`s or invalid/settlement price rows quarantined or counted.

5. **Untrimmed IDs allow whitespace duplicates/junk** — [analytics.py](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/analytics.py#L44-L46), [analytics.py](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/analytics.py#L60-L67)
   - `prepare_trades` checks `F.length(F.trim("record_id")) > 0` without trimming `record_id` (or `condition_id`/`token_id`). Verified in PySpark: `" r_space "` and `"r_space"` both enter `clean` as distinct fills.
   - `prepare_markets` uses `F.length("condition_id") > 0` without `trim`, allowing whitespace-only IDs like `"   "` to survive.

6. **Minor / Subtle Edge Cases**
   - **Hardcoded thresholds not recorded**: `0.30`, `24 HOURS`, and `>= 2` are hardcoded instead of parameterized with defaults and persisted per [IMPLEMENTATION.md](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/IMPLEMENTATION.md#L15) (*"Preserve the thresholds used for the run"*).
   - **Floating-point tie-break & sink ordering**: `qualifying_spend` is summed as `Double` (non-associative across partitions, so mathematically tied spends can diverge by 1 ULP and bypass the `wallet` tie-breaker). Also Spark `.orderBy()` in [analytics.py](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/analytics.py#L121) is not preserved by distributed ClickHouse/JSONL writes unless ClickHouse/Grafana re-sorts or a `rank` column is emitted.
   - **String tie-break on unpadded `<condition_id>:<ordinal>`**: `orderBy(F.desc("observation_utc"), "record_id")` ([analytics.py](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/analytics.py#L141)) is deterministic and documented, but `"park:10"` sorts before `"park:2"` when >9 fills share a timestamp.
   - **Implicit `clean`-only contract in `crowd_calibration`**: `crowd_calibration(trades, markets)` assumes `trades` was already joined with `markets` (`yes_token_id`, `cutoff_utc`, `resolved_utc`) via `prepare_trades`, which isn't documented or enforced.
   - **Sparse bins**: `calibration_bins` omits empty bins (0 markets); confirm with Fatih whether Grafana expects only populated bins or all 5 bins `0..4`.

---

### Missing Spark Requirements (Required by `IMPLEMENTATION.md` & `docs/peyman.md`)

1. **Kafka Structured Streaming ingestion & ClickHouse sink are not implemented yet** ([IMPLEMENTATION.md](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/IMPLEMENTATION.md#L47), [peyman.md](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/docs/peyman.md#L8), [orlando-producer.md](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/docs/orlando-producer.md#L63))
   - Missing: `readStream.format("kafka")`, filtering by Kafka `run_id` header, `from_json(..., TRADE_SCHEMA)`, static market-dimension join, checkpointing, and `foreachBatch` sink to ClickHouse / materialized clean trades.
   - **Streaming pitfall with current `prepare_trades`**: Running `prepare_trades` directly on a streaming DataFrame constructs valid plans, *but* `dropDuplicates(["run_id", "record_id"])` without a watermark holds unbounded state (and inside `foreachBatch` only deduplicates within a single micro-batch, failing to dedupe across micro-batches or a second replay unless the sink/materialized clean-trades layer deduplicates before final scoring). Also `replays` is an unbounded streaming aggregation.

2. **Missing event-time windowed trade count/volume table** ([peyman.md](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/docs/peyman.md#L7), [L27](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/docs/peyman.md#L27))
   - Required separate output table for replayed trade counts/volume per event-time window is absent from `spark/analytics.py`, `spark/peyman.ipynb`, and `datasets/fixtures/spark-output-examples.json`.

3. **Missing `wallet_shortlist.csv` generator** ([IMPLEMENTATION.md](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/IMPLEMENTATION.md#L44), [peyman.md](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/docs/peyman.md#L11-L12))
   - Required export of up to 50 normalized wallets per run (`run_id`, distinct markets, observed traded value, selection reason; prioritized by distinct markets DESC, traded value DESC, wallet ASC) is not implemented.

4. **Missing Polygon enrichment integration & elapsed-time-since-funding calculation** ([IMPLEMENTATION.md](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/IMPLEMENTATION.md#L53), [peyman.md](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/docs/peyman.md#L12))
   - `spark/analytics.py` has no `ENRICHMENT_SCHEMA`, no enrichment join helper, and no elapsed-time calculation at each qualifying trade (*"Calculate elapsed time at the trade only when the observed transfer precedes it"*).
   - The inline join in [peyman.ipynb](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/peyman.ipynb#L150-L154) only reads 4 of 7 enrichment fields, does not normalize `enrichment.wallet` or deduplicate `(run_id, wallet)`, does not join to `qualifying_fills`, does not compute cohort coverage, and never tests a matched wallet.
   - [spark-output-examples.json](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/datasets/fixtures/spark-output-examples.json) and the schema table in `peyman.ipynb` also omit the nullable enrichment/elapsed-time columns that Fatih needs for ClickHouse DDL.

---

### Issues in `spark/peyman.ipynb` & Fixture Test Coverage

1. **Runtime version mismatch & leaked local path** — [peyman.ipynb](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/peyman.ipynb#L10), [L27](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/peyman.ipynb#L27), [L35](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/spark/peyman.ipynb#L35)
   - Markdown cell 1 states *"PySpark 3.5.1 and Java 17. The local fixture was checked with Python 3.11."* (matching Compose's Spark 3.5), yet the committed cell output ran on **Spark 4.3.0 / Python 3.14.2** (with local Java 25.0.3 and `pandas 3.1.2`), emitting a `FutureWarning` (`pandas >= 3.0.0`) containing a local Windows path (`c:\Users\ada\...`). Align and pin versions with Orlando before running Kafka connectors (Spark 3.5 vs 4.x require completely different `spark-sql-kafka` Maven coordinates and Scala versions).
2. **Untested required edge cases in fixture/notebook** — [peyman.md](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/docs/peyman.md#L9-L10)
   - The fixture has only 1 qualifying wallet (`0xaaaa...`), so wallet tie-breaking (`qualifying_markets`, `qualifying_spend`, `wallet`) is untested.
   - Also untested in the notebook: `yes_price == 0.50` majority tie, `yes_price == 0.0` / `1.0` bin edges, equal-timestamp quote tie-break, `is_settlement=True` trade quarantine, matched wallet enrichment + post-trade transfer (`earliest_inbound_utc > trade_utc`), empty qualifying ranking, and assertion that outputs match [spark-output-examples.json](file:///c:/Users/ada/Documents/FHTW/5_WS26/BIGDA/oracle-of-polygon/datasets/fixtures/spark-output-examples.json).

---

### Recommended Fix Priority (for Peyman's `spark/` scope)
1. **Harden `spark/analytics.py`**: enforce `scope_tag == "non_crypto"`, deduplicate/validate unique `condition_id` in `prepare_markets`, trim IDs, add `trade_utc < resolved_utc` to `wallet_ranking`, detect conflicting duplicate `record_id` payloads in `prepare_trades` & `prices`, and parameterize thresholds.
2. **Add missing Spark modules & contracts**: `ENRICHMENT_SCHEMA` + enrichment join with preceding-transfer elapsed time on `qualifying_fills`, `wallet_shortlist` export, event-time windowed trade count/volume aggregation, and update `spark-output-examples.json` so Fatih can finalize ClickHouse DDL.
3. **Add Kafka Structured Streaming + ClickHouse sink** once Orlando confirms the pinned Spark/Kafka/Scala version (replacing the broken `bitnami/spark:3.5` tag and aligning with `requirements.txt`), ensuring replay-safe deduplication across micro-batches.
4. **Expand fixture/unit tests and clean `peyman.ipynb`** outputs (no leaked local paths or version contradictions).