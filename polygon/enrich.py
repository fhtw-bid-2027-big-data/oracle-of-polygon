import argparse
import csv
import json
import sys
from pathlib import Path

from dotenv import load_dotenv

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from polygon.cache import EnrichmentCache, LOOKUP_DEFINITION
from polygon.etherscan import find_inbound_collateral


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
    return list(dict.fromkeys(wallets))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--wallets", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--live", action="store_true")
    args = parser.parse_args()

    load_dotenv()
    wallets = read_wallets(args.wallets)
    cache = None
    try:
        cache = EnrichmentCache()
        cache.client.admin.command("ping")
    except Exception:
        cache = None

    rows = []
    for wallet in wallets:
        if cache:
            cached = cache.get(wallet)
            if cached and cached.get("lookup_status") in ("ok", "empty"):
                row = {
                    key: cached.get(key)
                    for key in (
                        "wallet",
                        "chain_id",
                        "earliest_inbound_utc",
                        "collateral_contract",
                        "evidence_ref",
                        "lookup_status",
                    )
                }
            else:
                row = find_inbound_collateral(wallet) if args.live else {
                    "run_id": args.run_id,
                    "wallet": wallet.strip().lower(),
                    "chain_id": 137,
                    "earliest_inbound_utc": None,
                    "collateral_contract": None,
                    "evidence_ref": "live_lookup_not_requested",
                    "lookup_status": "incomplete",
                }
                cache.put(row)
        else:
            row = find_inbound_collateral(wallet) if args.live else {
                "run_id": args.run_id,
                "wallet": wallet.strip().lower(),
                "chain_id": 137,
                "earliest_inbound_utc": None,
                "collateral_contract": None,
                "evidence_ref": "live_lookup_not_requested",
                "lookup_status": "incomplete",
            }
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
