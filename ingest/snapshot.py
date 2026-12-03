"""Freeze a bounded Polymarket snapshot from reviewed market slugs."""

import argparse
import gzip
import hashlib
import json
import platform
import re
import tempfile
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ingest.data_producer import (
    PAGE_SIZE, PRICES, TRADES, check_shared_transaction, collect_prices,
    collect_trades, has_timely_yes,
)
from ingest.gamma_producer import CLOB, GAMMA, RESOLUTIONS, iso_utc, utc_timestamp, verify_market

RULES = {"max_buy_price": 0.30, "hours_before_close": 24, "freshness_hours": 24, "repeated_markets": 2}


class PublicSource:
    def __init__(self, session, checkpoint):
        self.session = session
        self.checkpoint = checkpoint
        self.checkpoint.mkdir(parents=True, exist_ok=True)
        self.read_times = []
        retries = Retry(
            total=4,
            allowed_methods={"GET"},
            backoff_factor=1,
            status_forcelist=(429, 500, 502, 503, 504),
            respect_retry_after_header=True,
        )
        self.session.mount("https://", HTTPAdapter(max_retries=retries))

    def __call__(self, route, params):
        request_key = json.dumps([route, params], sort_keys=True).encode()
        page = self.checkpoint / (hashlib.sha256(request_key).hexdigest() + ".json")
        if not page.is_file():
            content = self._fetch_bytes(route, params)
            json.loads(content)
            pending = tempfile.NamedTemporaryFile(dir=self.checkpoint, delete=False)
            temporary = Path(pending.name)
            try:
                with pending:
                    pending.write(content)
                try:
                    page.hardlink_to(temporary)
                except FileExistsError:
                    pass
            finally:
                temporary.unlink()
        self.read_times.append(datetime.fromtimestamp(page.stat().st_mtime, timezone.utc))
        return json.loads(page.read_bytes(), parse_float=Decimal)

    def fetch(self, route, params):
        return json.loads(self._fetch_bytes(route, params), parse_float=Decimal)

    def _fetch_bytes(self, route, params):
        response = self.session.get(route, params=params, timeout=(10, 45))
        response.raise_for_status()
        return response.content


def json_line(row):
    fields = []
    for key, value in row.items():
        encoded = str(value) if isinstance(value, Decimal) else json.dumps(
            value, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        )
        fields.append(f"{json.dumps(key)}:{encoded}")
    return ("{" + ",".join(fields) + "}\n").encode("utf-8")


def write_rows(path, rows):
    with path.open("wb") as raw:
        if path.suffix == ".gz":
            with gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as compressed:
                compressed.writelines(map(json_line, rows))
        else:
            raw.writelines(map(json_line, rows))
    with path.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()
    return {"rows": len(rows), "sha256": digest, "bytes": path.stat().st_size}


def collect(args, source):
    markets, trades, prices = [], [], []
    evidence, exclusions = {}, []
    trade_coverage, history_coverage = [], []
    shared = None
    bounds = (RULES["hours_before_close"], RULES["freshness_hours"])
    for slug in args.slug:
        try:
            market, proof = verify_market(source, slug, {tag.casefold() for tag in args.scope_tag})
            condition = market["condition_id"]
            if condition in evidence:
                raise ValueError("Condition was already selected")
            fills, pages = collect_trades(source, market)
            history = []
            if args.price_source == "prices_history":
                history, details = collect_prices(source, market, *bounds)
                proof["price_history"] = details
            if shared is None:
                shared = check_shared_transaction(source.fetch, market, fills, pages)
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError, requests.RequestException) as error:
            reason = str(error) if not isinstance(error, requests.RequestException) else type(error).__name__
            exclusions.append({"slug": slug, "reason": reason})
            print(f"Excluded {slug} ({reason})", flush=True)
            continue

        proof["trade_pagination"] = {"complete": True, "page_rows": [size for _, size in pages]}
        proof["latest_trade_utc"] = max((row["trade_utc"] for row in fills), default=None)
        evidence[condition] = proof
        markets.append(market)
        trades.extend(fills)
        prices.extend(history)
        if has_timely_yes(fills, market, "trade_utc", *bounds):
            trade_coverage.append(condition)
        if has_timely_yes(history, market, "observation_utc", *bounds):
            history_coverage.append(condition)
        print(f"Verified {slug}, {len(fills)} fills in {len(pages)} pages", flush=True)

    if len(markets) < args.minimum_markets:
        raise ValueError(f"Only {len(markets)} of {args.minimum_markets} required markets passed verification")

    selected_coverage = history_coverage if args.price_source == "prices_history" else trade_coverage
    trade_times = [row["trade_utc"] for row in trades]
    closes = [row["close_utc"] for row in markets]
    manifest = {
        "run_id": args.run_id,
        "dataset_kind": "real",
        "retrieved_utc": iso_utc(datetime.now(timezone.utc)),
        "source": {
            "routes": [GAMMA, CLOB + "{condition_id}", RESOLUTIONS, TRADES]
            + ([PRICES] if args.price_source == "prices_history" else []),
            "requested_slugs": args.slug,
            "selection_note": args.selection_note,
            "required_non_crypto_scope_tags": args.scope_tag,
            "closed": True,
            "trade_query": {"taker_only": True, "limit": PAGE_SIZE},
            "trade_feed_bounds": "Per-condition API history window and default minimum size of 0.01 shares.",
            "close_basis": (
                "Gamma recorded closedTime, corroborated by closed and non-accepting Gamma/CLOB states "
                "and by checking all returned trade times. An earlier CLOB suspension time is unavailable."
            ),
            "cached_response_retrieval_utc": [
                iso_utc(min(source.read_times)), iso_utc(max(source.read_times)),
            ],
        },
        "selection_period_utc": {
            "first_market_close": min(closes, key=utc_timestamp),
            "last_market_close": max(closes, key=utc_timestamp),
            "first_trade": min(trade_times, default=None),
            "last_trade": max(trade_times, default=None),
        },
        "analysis_rules": RULES,
        "crowd_price_source": args.price_source,
        "coverage": {
            "eligible_markets": len(markets),
            "with_timely_yes_trade": len(trade_coverage),
            "with_selected_timely_yes_price": len(selected_coverage),
            "conditions_with_timely_yes_trade": trade_coverage,
            "conditions_with_selected_timely_yes_price": selected_coverage,
            "observed_wallets": len({row["wallet"] for row in trades}),
        },
        "market_evidence": evidence,
        "shared_transaction_source_reread": shared,
        "exclusions": exclusions,
        "units": {"timestamps": "UTC", "prices": "collateral per share", "size": "shares"},
        "versions": {"python": platform.python_version(), "requests": requests.__version__},
    }
    trade_file = "trades.jsonl.gz" if args.gzip_trades else "trades.jsonl"
    inputs = {"markets.jsonl": markets, trade_file: trades}
    if args.price_source == "prices_history":
        inputs["prices.jsonl"] = prices
    return manifest, inputs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id")
    parser.add_argument("--slug", action="append", required=True, help="Reviewed Gamma market slug")
    parser.add_argument("--scope-tag", action="append", help="Allowed CLOB scope tag, default Sports")
    parser.add_argument("--selection-note", help="Provenance for the reviewed list of slugs")
    parser.add_argument("--price-source", choices=("trade", "prices_history"), default="trade")
    parser.add_argument("--minimum-markets", type=int, default=3)
    parser.add_argument("--gzip-trades", action="store_true")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", args.run_id):
        parser.error("Use a lowercase run ID containing only letters, digits and hyphens")
    if not 1 <= args.minimum_markets <= len(args.slug):
        parser.error("--minimum-markets must be between 1 and the number of requested slugs")
    if len(set(args.slug)) != len(args.slug):
        parser.error("Repeat --slug only with distinct reviewed markets")
    args.scope_tag = args.scope_tag or ["Sports"]

    destination = Path("datasets/demo") / args.run_id
    if destination.exists():
        parser.error(f"{destination} already exists. Use a new run ID for a new snapshot.")
    with requests.Session() as session:
        source = PublicSource(session, Path("data/ingest") / args.run_id)
        try:
            manifest, inputs = collect(args, source)
        except ValueError as error:
            parser.exit(1, f"{error}. Cached pages remain in {source.checkpoint}.\n")

    with tempfile.TemporaryDirectory(dir=destination.parent) as temp:
        staging = Path(temp) / args.run_id
        staging.mkdir()
        manifest["files"] = {name: write_rows(staging / name, rows) for name, rows in inputs.items()}
        (staging / "manifest.json").write_text(
            json.dumps(manifest, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
            encoding="utf-8",
            newline="\n",
        )
        staging.rename(destination)
    trade_count = manifest["files"]["trades.jsonl.gz" if args.gzip_trades else "trades.jsonl"]["rows"]
    print(f"Froze {destination} with {manifest['coverage']['eligible_markets']} markets and {trade_count} taker fills.")


if __name__ == "__main__":
    main()
