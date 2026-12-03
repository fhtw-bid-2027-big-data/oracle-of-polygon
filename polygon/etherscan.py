import os
import time
from datetime import datetime, timezone
from typing import Iterable
from urllib.parse import urlencode

import requests

CHAIN_ID = 137
ETHERSCAN_V2_URL = "https://api.etherscan.io/v2/api"

COLLATERAL_CONTRACTS = {
    "0x2791bca1f2de4661ed88a30c99a7a9449aa84174": "USDC.e",
    "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359": "USDC",
    "0xc2132d05d31c914a87c6611c10748aeb04b58e8f": "USDT",
}


def normalize_wallet(wallet: str) -> str:
    value = wallet.strip().lower()
    if not value.startswith("0x") or len(value) != 42:
        raise ValueError("Wallet must be a 20-byte 0x-prefixed address")
    int(value[2:], 16)
    return value


def utc_iso(timestamp: str) -> str:
    return datetime.fromtimestamp(int(timestamp), tz=timezone.utc).isoformat(
        timespec="seconds"
    ).replace("+00:00", "Z")


def find_inbound_collateral(
    wallet: str,
    *,
    api_key: str | None = None,
    session: requests.Session | None = None,
    timeout: float = 30,
    pause_seconds: float = 0.21,
    page_size: int = 1000,
) -> dict:
    wallet = normalize_wallet(wallet)
    api_key = api_key or os.getenv("ETHERSCAN_API_KEY")
    if not api_key:
        return enrichment_row(wallet, "error", evidence_ref="missing_api_key")

    http = session or requests.Session()
    page = 1
    first_error = None
    total_results = 0

    while page <= 1000:
        params = {
            "chainid": CHAIN_ID,
            "module": "account",
            "action": "tokentx",
            "address": wallet,
            "apikey": api_key,
            "sort": "asc",
            "page": page,
            "offset": page_size,
        }
        try:
            response = http.get(
                ETHERSCAN_V2_URL,
                params=params,
                timeout=timeout,
                headers={"Accept": "application/json"},
            )
            response.raise_for_status()
            payload = response.json()
        except (requests.RequestException, ValueError) as exc:
            first_error = str(exc)
            break

        status = str(payload.get("status", ""))
        message = str(payload.get("message", "")).lower()
        if status != "1":
            if "no transactions found" in message or "no transactions" in message:
                return enrichment_row(wallet, "empty")
            first_error = message or "Etherscan API returned a non-success status"
            break

        results = payload.get("result") or []
        if not isinstance(results, list):
            first_error = "unexpected Etherscan result shape"
            break
        total_results += len(results)

        for transfer in results:
            if str(transfer.get("to", "")).lower() != wallet:
                continue
            contract = str(transfer.get("contractAddress", "")).lower()
            if contract not in COLLATERAL_CONTRACTS:
                continue
            try:
                value = int(transfer["value"])
                token_decimals = int(transfer["tokenDecimal"])
                timestamp = int(transfer["timeStamp"])
            except (KeyError, TypeError, ValueError):
                continue
            if value <= 0:
                continue
            if token_decimals < 0:
                continue
            block = str(transfer.get("blockNumber", "")).strip()
            evidence_ref = f"etherscan-v2:{block}:{transfer.get('hash', '')}"
            return enrichment_row(
                wallet,
                "ok",
                earliest_inbound_utc=utc_iso(str(timestamp)),
                collateral_contract=contract,
                evidence_ref=evidence_ref,
            )

        if len(results) < page_size:
            return enrichment_row(wallet, "empty")
        page += 1
        time.sleep(pause_seconds)

    if first_error:
        return enrichment_row(wallet, "error", evidence_ref=f"etherscan-error:{first_error}")
    if total_results:
        return enrichment_row(wallet, "incomplete")
    return enrichment_row(wallet, "empty")


def enrichment_row(
    wallet: str,
    lookup_status: str,
    *,
    earliest_inbound_utc: str | None = None,
    collateral_contract: str | None = None,
    evidence_ref: str | None = None,
) -> dict:
    if lookup_status != "ok":
        earliest_inbound_utc = None
        collateral_contract = None
    return {
        "run_id": None,
        "wallet": normalize_wallet(wallet),
        "chain_id": CHAIN_ID,
        "earliest_inbound_utc": earliest_inbound_utc,
        "collateral_contract": collateral_contract,
        "evidence_ref": evidence_ref,
        "lookup_status": lookup_status,
    }
