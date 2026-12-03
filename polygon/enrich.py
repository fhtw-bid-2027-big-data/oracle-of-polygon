import argparse
import csv
import json
import sys
from pathlib import Path

from dotenv import load_dotenv

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from polygon.cache import EnrichmentCache
from polygon.etherscan import enrichment_row, find_inbound_collateral, normalize_wallet


def read_wallets(path: Path) -> list[str]:
    wallets = []
    if path.suffix == ".csv":
        with path.open(newline="", encoding="utf-8") as handle:
            reader = csv.DictReader(handle)
            if "wallet" not in (reader.fieldnames or []):
                raise ValueError("Shortlist CSV must have a wallet column")
            wallets = [row["wallet"] for row in reader if row.get("wallet")]
    else:
        with path.open(encoding="utf-8") as handle:
            wallets = [
                json.loads(line)["wallet"]
                for line in handle
                if line.strip()
            ]
    return list(dict.fromkeys(normalize_wallet(wallet) for wallet in wallets))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--wallets", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument(
        "--live",
        action="store_true",
        help="Query Etherscan for wallets without a verified transfer in the current cache.",
    )
    args = parser.parse_args()

    load_dotenv()
    wallets = read_wallets(args.wallets)
    cache = None
    try:
        cache = EnrichmentCache()
    except Exception:
        cache = None

    rows = []
    for wallet in wallets:
        cached = cache.get(wallet) if cache else None
        cached_status = cached.get("lookup_status") if cached else None
        if cached_status == "ok" or (cached_status == "empty" and not args.live):
            row = enrichment_row(
                wallet,
                cached_status,
                earliest_inbound_utc=cached.get("earliest_inbound_utc"),
                collateral_contract=cached.get("collateral_contract"),
                evidence_ref=cached.get("evidence_ref"),
            )
        elif args.live:
            row = find_inbound_collateral(wallet)
            if cache:
                cache.put(row)
        else:
            row = enrichment_row(wallet, "incomplete", evidence_ref="live_lookup_not_requested")
        row["run_id"] = args.run_id
        rows.append(row)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8", newline="\n") as handle:
        for row in rows:
            handle.write(json.dumps(row, separators=(",", ":")) + "\n")

    counts = {}
    for row in rows:
        counts[row["lookup_status"]] = counts.get(row["lookup_status"], 0) + 1
    print(json.dumps({"run_id": args.run_id, "rows": len(rows), "counts": counts}))
    if cache:
        cache.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
