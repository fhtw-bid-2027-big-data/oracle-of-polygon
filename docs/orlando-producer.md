# Orlando's Polymarket producer handoff

The five-market integration sample is `demo-2026-12-03-verified`. The expanded demo input is `demo-2026-12-03-soccer`. Kafka replays the frozen trade rows, and Spark joins them to the frozen market dimension. [Sample manifest](../datasets/demo/demo-2026-12-03-verified/manifest.json) · [Demo manifest](../datasets/demo/demo-2026-12-03-soccer/manifest.json) · [Run instructions](../README.md)

| File | One row represents | Consumer |
| --- | --- | --- |
| `markets.jsonl` | One eligible condition with its two tokens, verified winner and times | Spark's static market dimension |
| `trades.jsonl`, `trades.jsonl.gz` or numbered trade parts | One observed taker-side fill | Spark file reader and Kafka |
| `prices.jsonl` | One price-history point for one requested Yes token, when the run uses price history | Spark crowd calibration |
| `manifest.json` | One snapshot with selection, source evidence, coverage, analysis rules and file hashes | All three teammates |

JSONL uses UTF-8 and LF with one flat object per line. IDs are strings, including decimal token IDs that can exceed 64 bits. Prices and share sizes are JSON numbers preserving source precision. Timestamps end in `Z`. Missing optional fields use JSON `null`. [Git attributes](../datasets/demo/.gitattributes) · [Spark schemas](../spark/analytics.py)

## 1. Build the market dimension

Run `python -m ingest.snapshot` from the repository root with a new run ID and one `--slug` per reviewed market. Supply `--scope-tag Soccer` for this cohort, `--price-source prices_history` for its crowd measurement and `--gzip-trades` to compress the trade output. The demo manifest retains the Gamma discovery query, slug order, selected period, and all excluded slugs. [Snapshot CLI](../ingest/snapshot.py) · [Demo selection](../datasets/demo/demo-2026-12-03-soccer/manifest.json)

| Spark input | Verification and source |
| --- | --- |
| `condition_id`, `question` | Retrieve one exact closed Gamma market for each slug. Copy its `conditionId` and question. |
| `scope_tag` | Require a reviewed non-crypto CLOB tag and reject crypto categories or tags. The demo cohort uses the `Soccer` tag and emits `non_crypto`. |
| `yes_token_id`, `no_token_id` | Pair Gamma's `outcomes` and `clobTokenIds` arrays by index. Require one Yes and one No with distinct token IDs and the same mapping in CLOB. |
| `winner_token_id` | Require one CLOB token with `winner=true` and a matching single positive payout in the final Data API resolution. Exclude ambiguous, split and contradictory outcomes. |
| `close_utc` | Use Gamma's timezone-aware `closedTime`. Require both Gamma and CLOB to report closed and no longer accepting orders, and reject any condition with an observed trade after the reported close. Store the scheduled end separately for reference. Exact earlier CLOB suspension times are unavailable, so the cutoff is relative to Gamma's recorded close. |
| `resolved_utc` | Require a final `resolved` status and a complete `resolved_at` on the same condition from `GET /v2/resolutions`. Preserve the source and reported block when present. Exclude rows with missing times or final resolution before recorded close. |

[Market verification](../ingest/gamma_producer.py) · [Gamma markets](https://docs.polymarket.com/api-reference/markets/list-markets) · [Resolution API](https://docs.polymarket.com/api-reference/markets/get-resolution-state)

## 2. Collect fills and assign replay IDs

Request `GET /v2/trades?condition=<condition_id>&taker_only=true&limit=250` for each accepted condition. Follow `pagination.next_cursor` until null. Keep BUY and SELL on both tokens. Coverage refers to the observed per-condition API feed, which uses a three-year history window and a default minimum fill size of 0.01 shares. [Trades API](https://docs.polymarket.com/api-reference/feeds/list-trades)

| Spark input | Data API v2 mapping |
| --- | --- |
| `condition_id`, `token_id` | Copy both strings and validate against the frozen market and its token pair. |
| `wallet` | Trim and lowercase `proxy_wallet` and require a full `0x` address. |
| `side`, `price`, `size` | Uppercase `BUY` or `SELL`, with finite price in [0, 1] and positive size in shares. |
| `trade_utc` | Convert the integer Unix-second `timestamp` to UTC. |
| `transaction_hash` | Copy the transaction hash if supplied. |
| `record_id` | Assign `<condition_id>:<one-based row ordinal>` within the completed taker feed for that market. |

A transaction hash can describe several source rows. An ordinal counts occurrences in source page order. Replaying a frozen row retains the same key `(run_id, record_id)`. A new collection uses a new run ID because the public API supplies no permanent occurrence ID or guaranteed ordering across collections. The demo taker feed has no shared-hash pair. A separate live diagnostic with `taker_only=false` found two distinct maker rows in the same transaction, confirmed them on an independent re-read, and replayed each key twice on its own topic. [Occurrence diagnostic](orlando.md#status) · [Trade normalization](../ingest/data_producer.py)

Successful requests are atomically cached under ignored `data/ingest/<run_id>/`, keyed by route and parameters including the request cursor. The client retries throttling and transient failures. Re-run the same command after an interruption before publication to reuse saved pages. Repeated cursors, invalid rows and unfinished pagination exclude that market. The manifest distinguishes completed feeds from excluded candidates. A run publishes atomically after the minimum number of markets pass verification. [Collection workflow](../ingest/snapshot.py)

## 3. Supply price history if trade coverage is insufficient

Trade-based coverage asks how many eligible markets have a Yes-token fill between 48 and 24 hours before the recorded close, inclusive, strictly before resolution. The expanded run covers 17 of 25 markets by that measure. The selected `prices_history` source covers 25 of 25, so Spark uses price history for the entire run. [Demo coverage](../datasets/demo/demo-2026-12-03-soccer/manifest.json)

Request `GET /v2/prices-history` by Yes `token_id`, with `start = floor(window_start_epoch_seconds)` and `end = floor(cutoff_epoch_seconds) + 1` for the API's exclusive end. The manifest records page count, request bounds and returned `resolution_seconds` per market. Spark applies the exact timestamp bounds. [Price-history API](https://docs.polymarket.com/api-reference/markets/get-a-tokens-price-history)

Each row carries `condition_id`, `token_id`, `observation_utc`, numeric `price`, integer `resolution_seconds`, `price_source="prices_history"`, and `is_settlement` from `resolution_seconds == 0`. Use `price:<token_id>:<timestamp>:<resolution_seconds>` as the observation ID. Matching copies collapse and conflicting copies exclude the market. The zero-width filter excludes settlement points and can also exclude a zero-width terminal tick. Spark selects the latest timely Yes observation among the remaining points, breaking ties by the lowest record ID. [Price normalization](../ingest/data_producer.py) · [Price-history API](https://docs.polymarket.com/api-reference/markets/get-a-tokens-price-history) · [Calibration rules](../IMPLEMENTATION.md#rules-and-acceptance-checks)

## 4. Freeze, replay and hand off

1. Use the manifest's `run_id`, `analysis_rules` and `crowd_price_source` across ingestion and Spark. Verify row counts and SHA-256 for the delivered bytes, including compression. The manifest records selection, timestamps, source evidence, per-condition pagination, coverage, exclusions, units and library versions. [Demo manifest](../datasets/demo/demo-2026-12-03-soccer/manifest.json)
2. Set `KAFKA_BOOTSTRAP` and run `python -m ingest.replay <snapshot-path> --topic <replay-topic>`. Replay configures `message.timestamp.type=LogAppendTime` before publishing. Kafka stores the original JSON object as the value, `<run_id>|<record_id>` as the UTF-8 key, and one UTF-8 `run_id` header. The payload retains the historical `trade_utc` for Spark's event-time calculations. Use `--verify-only 2` after two publishes to verify the retained bytes and IDs. [Replay instructions](../README.md) · [Kafka topic settings](https://kafka.apache.org/39/configuration/topic-level-configs/)
3. Use the unchanged market dimension and selected price history for the file and Kafka reads. On the Kafka path, Spark filters by the run header and uses the same work directory on restart. Compare the clean counts, qualifying rows, calibration and UTC activity before and after the second publish. [Verification command](../README.md) · [Spark Kafka reader](../spark/kafka_replay.py)
4. Give Peyman the commit, run ID, counts, cutoff coverage and an example token join. Give Fatih an observed wallet and the same run ID. Fatih receives one typed Spark result per ClickHouse table carrying the run and its table key. [Relay-ready messages](orlando.md#messages-to-relay) · [Example result rows](../datasets/fixtures/spark-output-examples.json)

The `spark-fixture-v2` smoke check starts with 3 markets and 10 trade rows. One replay, one invalid price and one unmatched token leave 7 clean fills. The expected wallet has two qualifying markets, three fills and 10 units of spend. The 60–80% bin contains two markets with mean Yes price 0.70 and actual Yes rate 0.50. The four empty bins carry count zero and null rates. [Spark notebook](../spark/peyman.ipynb)
