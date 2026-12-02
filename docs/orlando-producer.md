# Orlando's Polymarket producer handoff

Deliver the first **3–5 verified, resolved, non-crypto Yes/No markets** in `datasets/demo/<run_id>/`. Freeze the normalized files first. Kafka then replays those same trade rows, and Spark joins them to the frozen market file. This gives collection, batch analysis and replay a single definition of a fill. [Implementation plan](../IMPLEMENTATION.md) · [Spark schemas](../spark/analytics.py)

| File | One row represents | Consumer |
| --- | --- | --- |
| [markets.jsonl](../datasets/fixtures/markets.jsonl) | One eligible condition with its two tokens, verified winner and times | Spark's static market dimension |
| [trades.jsonl](../datasets/fixtures/trades.jsonl) | One observed taker-side fill | Spark file reader and Kafka topic `trades` |
| `prices.jsonl` (when needed) | One observation for one requested Yes token | Spark's alternative crowd price source |
| `manifest.json` | One snapshot with selection, provenance, coverage and file hashes | All three teammates |

Use UTF-8 JSON Lines, one flat object per line. Larger trade files can use `trades-00001.jsonl.gz` and subsequent numbered parts listed in the manifest. Use JSON strings for every ID, including decimal token IDs that can exceed 64 bits. Use JSON numbers for prices and share sizes, preserve fractional shares and retain the precision returned by the API. Spark reads these as doubles for the retrospective analysis. Emit timestamps as UTC ISO 8601 strings ending in `Z`, preserving source precision. Use JSON `null` for a missing optional value. Keep HTTP pagination and evidence in the manifest.

## 1. Build the market dimension

Request closed Gamma markets, then apply the checks below **before** writing or publishing them. The current `ingest/gamma_producer.py` requests open markets and publishes its category-filtered list. [Gamma markets](https://docs.polymarket.com/api-reference/markets/list-markets)

| Spark input | How to produce it |
| --- | --- |
| `condition_id`, `question` | Copy Gamma `conditionId` and `question`. Use the condition ID for the trade join. |
| `scope_tag` | Emit `non_crypto` after confirming scope from the market or event tags and the question. Save the source tag/slug or other supporting evidence per condition. A missing category requires another source of scope evidence. |
| `yes_token_id`, `no_token_id` | Decode the JSON strings in `outcomes` and `clobTokenIds`. Pair labels with token IDs **by array index**, then select by the Yes and No labels. Check for two distinct tokens and exactly one of each label. |
| `winner_token_id` | Verify final resolution and a single winning outcome. Match final payouts to outcome order, or match the CLOB token with `winner=true` to the verified token pair. Exclude void, split, ambiguous or contradictory results. |
| `close_utc` | Supply **actual trading close**. Record the source field, original value and evidence that trading closed at that instant. Gamma supplies `endDate` and may supply `closedTime`. The two differed in the checked market. A scheduled end, last observed fill or oracle settlement alone cannot establish this cutoff. |
| `resolved_utc` | Use final `resolved_at` when available. Otherwise verify the final resolution event and use its block timestamp. The sampled UMA row contained `last_update_timestamp` and a transaction hash but lacked `resolved_at`. Verify what the update refers to before using it. |

Query `GET /v2/resolutions?condition=<condition_id>` and retain the status, relevant payouts or winner evidence, timestamp source and transaction reference. Keep one accepted market row per condition. Record excluded conditions and reasons in the manifest when scope, winner or a required time cannot be verified. [Resolution API](https://docs.polymarket.com/api-reference/markets/get-resolution-state) · [Checked CLOB market with token-level winners](https://clob.polymarket.com/markets/0x7f0da46b88cb834f083d800db5a718420a13fb78107d23401ae3497dcba8df5f)

## 2. Collect fills and assign replay IDs

For each accepted condition request `GET /v2/trades?condition=<condition_id>&taker_only=true&limit=1000`. Read the rows in `data` and follow `pagination.next_cursor` until it is null. Keep BUY and SELL on both tokens. Spark needs these for the participation denominator and observed Yes prices. A row is already on its taker side. [Trades API](https://docs.polymarket.com/api-reference/feeds/list-trades)

| Spark input | Data API v2 mapping |
| --- | --- |
| `condition_id`, `token_id` | Copy both strings and check the pair against the requested market. |
| `wallet` | Trim and lowercase `proxy_wallet`. Preserve the full `0x` address. |
| `side`, `price`, `size` | Uppercase `BUY` or `SELL`, price in [0, 1], positive size in shares. Reject missing or non-finite numbers. |
| `trade_utc` | Convert the integer `timestamp` from Unix **seconds** to UTC. |
| `transaction_hash` | Copy the transaction hash when present, otherwise emit null. |
| `record_id` | Generate a snapshot-local source occurrence ID as described below. |

The public feed supplies a transaction hash. Several fills in the same transaction can share it, and the schema gives no guarantee that the remaining public fields distinguish them. Assign `<condition_id>:<one-based row ordinal>` within the completed, frozen taker feed for that condition. Count source rows in page order, before filtering or repartitioning. For example, two rows in one transaction can have IDs `park:1` and `park:2` even with the same wallet, token, second, price and size. Replaying the first row sends `park:1` again. The logical key is `(run_id, record_id)`. This identifies a row within the published snapshot. A fresh collection can have different ordering and gets a new run ID.

Persist each fetched page once under its request cursor, then advance the checkpoint. A retry of that cursor reuses or replaces that page. Assemble ordinals from the completed page sequence. On timeout, repeated cursor or incomplete pagination, mark the condition incomplete and resume or exclude it before publishing. A conflicting payload for the same final key requires investigation. Compare a real shared-hash example against the source before freezing, and document any ambiguity in upstream fill identity.

Write each frozen fill with the fields above. The current trade prototype prints page counts. Spark also recognizes the optional settlement flag from the earlier fixture. One normalized fixture trade is

```json
{"record_id":"library:1","condition_id":"library","token_id":"202","wallet":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","side":"BUY","price":0.30,"size":20,"trade_utc":"2026-11-23T12:00:00Z","transaction_hash":null}
```

## 3. Supply price history if trade coverage is insufficient

Start with `crowd_price_source: "trade"` in the manifest. Report how many eligible markets have a Yes-token fill between **48 and 24 hours before actual close**, inclusive and strictly before resolution. If the team selects historical prices, set `crowd_price_source` to `"prices_history"` and collect that source for **every** eligible condition. A market with only stale or settlement points counts as missing. Publish one source per run so Fatih's bin has a single interpretation.

Use `GET /v2/prices-history` with the market's `yes_token_id` as `token_id`. To cover the inclusive window using the API's integer-second, exclusive end, set `start = floor(cutoff_epoch_seconds) - 86400` and `end = floor(cutoff_epoch_seconds) + 1`. Here `cutoff` is actual close minus 24 hours. Follow the cursor to the end and preserve the returned observation timestamp. Spark applies the exact timestamp bounds. Record the requested and returned bucket widths in the manifest. [Price-history API](https://docs.polymarket.com/api-reference/markets/get-a-tokens-price-history)

Each history row carries `condition_id` and `token_id` from the request, `observation_utc` converted from the returned Unix-second `timestamp`, numeric `price`, integer `resolution_seconds`, and `price_source="prices_history"`. Set the boolean `is_settlement` from `resolution_seconds == 0`. This distinguishes a terminal payout from an ordinary observed price of 0 or 1. Set `record_id` to `price:<token_id>:<timestamp>:<resolution_seconds>`. Verify overlapping requests agree on the value for that key. Spark excludes settlement points and selects the latest timely Yes observation, breaking timestamp ties by record ID. Peyman reads history with `PRICE_SCHEMA` and attaches the manifest's `run_id`. Load `rules = AnalysisRules(**manifest["analysis_rules"])` and pass those rules to market preparation, wallet ranking and calibration. Use `crowd_calibration(clean, markets, history, rules=rules, run_id=run_id)` for history. Omit the history argument for trade prices. [Example history rows](../datasets/fixtures/prices.jsonl)

## 4. Freeze, replay and hand off

1. Write `manifest.json` with the run ID, `dataset_kind`, `retrieved_utc`, selection period, `crowd_price_source`, routes and filters, versions, units, per-condition pagination completion, source evidence, coverage and exclusions. Record the rules under `analysis_rules`, initially `{"max_buy_price":0.30,"hours_before_close":24,"freshness_hours":24,"repeated_markets":2}`. List every input file in `files` with its row count and SHA-256 of the delivered bytes, including compression when applicable. Distinguish a completed empty feed from a failed request. Remove secrets from recorded URLs. [Fixture manifest](../datasets/fixtures/manifest.json)
2. Read the broker address from the environment. Create the replay topic with `--config message.timestamp.type=LogAppendTime` so Kafka retention starts when the replay is written. Replay each frozen trade as its original UTF-8 JSON object in the Kafka value, key `<run_id>|<record_id>`, header `run_id` as UTF-8 bytes. Keep the original `trade_utc` in the payload for Spark's event-time calculations. The market dimension stays in its frozen file. On file reads Spark obtains the run ID from the containing manifest. On Kafka reads select the matching run header before decoding the value with `from_json(..., TRADE_SCHEMA)`. Wait for broker acknowledgements and confirm the published row count is still readable after retention runs. [Kafka topic settings](https://kafka.apache.org/39/configuration/topic-level-configs/)
3. Give Peyman the commit, snapshot path, run ID and file counts, plus one known condition/token/winner join and its time evidence. Include the trade-based and selected-source price coverage. Give Fatih a few normalized wallets. On Orlando's laptop compare clean counts, qualifying evidence and calibration after two replays.

Fatih receives one typed Spark result per ClickHouse table. Each row carries `run_id` and its table key. For a file handoff, write the flat rows as one JSONL file per table. The example JSON bundles these rows by table name for inspection. The same columns support both price sources, with `price_source` on each market observation. [Output keys and types](../spark/peyman.ipynb) · [Example result rows](../datasets/fixtures/spark-output-examples.json)

The local fixture `spark-fixture-v2` has 3 markets and 10 trade input rows. One replay, one invalid price and one unmatched token leave 7 clean fills. The expected wallet has 2 qualifying markets, 3 fills and 10 units of spend. Of the five calibration bins, the 60–80% bin has 2 markets, a mean Yes price of 0.70 and a Yes rate of 0.50. The four empty bins carry count 0 and null rates. Run all cells in the Spark notebook to check the trade and price-history paths.

On 2 December 2026, a read-only check on one real Yes/No market matched the trade tokens to Gamma and the winning token to CLOB. Spark 3.5.1 decoded two normalized taker fills and one normalized price-history row with their token strings and UTC times intact. This sample exercised the field mapping. Complete pagination, actual close evidence and the Kafka-to-ClickHouse replay are still checks for the demo snapshot. [Sample market](https://gamma-api.polymarket.com/markets/slug/acle-por-kas-2026-12-02-exact-score-1-1)
